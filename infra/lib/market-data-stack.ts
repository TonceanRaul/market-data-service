import * as path from 'node:path';
import { CfnOutput, Duration, RemovalPolicy, Stack, StackProps, Validations } from 'aws-cdk-lib';
import { AccessLogFormat } from 'aws-cdk-lib/aws-apigateway';
import * as apigw from 'aws-cdk-lib/aws-apigatewayv2';
import { HttpServiceDiscoveryIntegration } from 'aws-cdk-lib/aws-apigatewayv2-integrations';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import { Platform } from 'aws-cdk-lib/aws-ecr-assets';
import * as ecs from 'aws-cdk-lib/aws-ecs';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as sd from 'aws-cdk-lib/aws-servicediscovery';
import { Construct } from 'constructs';
import { Website } from './website';

export interface MarketDataStackProps extends StackProps {
  /** arm64 (Graviton) is about 20% cheaper; amd64 builds faster on an Intel/AMD computer. */
  readonly arch: 'arm64' | 'amd64';
}

const REPO = path.join(__dirname, '..', '..');
const NAMESPACE = 'marketdata.internal';
const GRPC_PORT = 50051;
const METRICS_PORT = 9100;
const GRAFANA_PORT = 3000;

/**
 * Three ECS Fargate services in one VPC:
 *
 *   market-data  the server: WebSocket out to the exchanges, gRPC in
 *   redis        hot state; a separate service, so it survives a deployment of the server
 *   monitoring   Prometheus + Grafana in one task
 *
 * Public, read-only and over HTTPS: the website (website.ts, output SiteUrl) and the Grafana dashboards,
 * through API Gateway (output PublicUrl).
 * No task accepts traffic from the internet directly. You reach gRPC and Prometheus through an SSM
 * tunnel (deploy/fleet.ps1 tunnel), which is authenticated by IAM and needs no open port. Programs
 * inside the VPC connect to market-data.marketdata.internal:50051 with the ClientSecurityGroup attached.
 *
 * Cost choices: public subnets without a NAT gateway (tasks have public IPs for outbound traffic, the
 * security groups block inbound), Redis on Fargate instead of ElastiCache, API Gateway instead of a
 * load balancer (pay per request, no hourly price), and task counts owned by
 * deploy/fleet.ps1, so the stack costs almost nothing while it is switched off.
 */
export class MarketDataStack extends Stack {
  /** Declared instead of looked up, so synth needs no AWS credentials. */
  override get availabilityZones(): string[] {
    return ['a', 'b'].map((z) => `${this.region}${z}`);
  }

  constructor(scope: Construct, id: string, props: MarketDataStackProps) {
    super(scope, id, props);
    const arm = props.arch === 'arm64';
    const platform = arm ? Platform.LINUX_ARM64 : Platform.LINUX_AMD64;
    const runtimePlatform: ecs.RuntimePlatform = {
      cpuArchitecture: arm ? ecs.CpuArchitecture.ARM64 : ecs.CpuArchitecture.X86_64,
      operatingSystemFamily: ecs.OperatingSystemFamily.LINUX,
    };

    // ---------- Network ----------
    const vpc = new ec2.Vpc(this, 'Vpc', {
      availabilityZones: this.availabilityZones,
      natGateways: 0,
      subnetConfiguration: [{ name: 'public', subnetType: ec2.SubnetType.PUBLIC, cidrMask: 24 }],
    });
    const cluster = new ecs.Cluster(this, 'Cluster', {
      vpc,
      clusterName: 'market-data',
      defaultCloudMapNamespace: { name: NAMESPACE, type: sd.NamespaceType.DNS_PRIVATE, vpc },
    });
    const sg = (name: string, description: string) => new ec2.SecurityGroup(this, name, { vpc, description });
    const clientSg = sg('ClientSg', 'Attach to programs that read market data over gRPC');
    const serverSg = sg('ServerSg', 'market-data: gRPC from clients, metrics from monitoring');
    const redisSg = sg('RedisSg', 'redis: market-data only');
    const monitoringSg = sg('MonitoringSg', 'monitoring: Grafana from API Gateway only');
    const publicLinkSg = sg('PublicLinkSg', 'API Gateway VPC link to Grafana');
    serverSg.addIngressRule(clientSg, ec2.Port.tcp(GRPC_PORT), 'gRPC clients');
    serverSg.addIngressRule(monitoringSg, ec2.Port.tcp(METRICS_PORT), 'Prometheus');
    monitoringSg.addIngressRule(publicLinkSg, ec2.Port.tcp(GRAFANA_PORT), 'API Gateway');
    redisSg.addIngressRule(serverSg, ec2.Port.tcp(6379), 'market-data');

    // ---------- Helpers ----------
    const task = (name: string, cpu: number, memoryLimitMiB: number) => {
      const td = new ecs.FargateTaskDefinition(this, `${name}Task`, { cpu, memoryLimitMiB, runtimePlatform });
      Validations.of(td).acknowledge({
        id: 'AwsSolutions-ECS2',
        reason: 'Environment variables hold non-secret configuration only (all feeds are public).',
      });
      Validations.of(td).acknowledge({
        id: 'AwsSolutions-IAM5',
        reason: 'CDK-generated: ecr:GetAuthorizationToken and the ECS Exec channel (ssmmessages) do not support resource scoping.',
      });
      return td;
    };
    const logging = (name: string) =>
      ecs.LogDrivers.awsLogs({
        streamPrefix: name,
        logGroup: new logs.LogGroup(this, `${name}Logs`, {
          logGroupName: `/market-data/${name}`,
          retention: logs.RetentionDays.ONE_WEEK,
          removalPolicy: RemovalPolicy.DESTROY,
        }),
      });
    const service = (
      name: string,
      taskDefinition: ecs.FargateTaskDefinition,
      group: ec2.ISecurityGroup,
      more: { cloudMap?: ecs.CloudMapOptions; minHealthyPercent: number },
    ) =>
      new ecs.FargateService(this, `${name}Service`, {
        cluster,
        serviceName: name,
        taskDefinition,
        // No desiredCount: a deployment then never starts or stops anything; fleet.ps1 does. (Creating
        // the stack for the first time does start one task per service.)
        assignPublicIp: true, // outbound only, instead of a NAT gateway
        securityGroups: [group],
        minHealthyPercent: more.minHealthyPercent,
        maxHealthyPercent: 200,
        circuitBreaker: { enable: true, rollback: true },
        enableExecuteCommand: true, // required for the SSM tunnel
        cloudMapOptions: more.cloudMap && { name, dnsTtl: Duration.seconds(10), ...more.cloudMap },
      });
    const byAddress: ecs.CloudMapOptions = { dnsRecordType: sd.DnsRecordType.A };

    // ---------- Redis ----------
    const redisTask = task('redis', 256, 512);
    redisTask.addContainer('redis', {
      image: ecs.ContainerImage.fromRegistry('public.ecr.aws/docker/library/redis:8.12.2-alpine'),
      // A cache of data that is seconds old: no persistence. Protected by its security group.
      command: ['redis-server', '--save', '', '--appendonly', 'no', '--maxmemory', '256mb', '--maxmemory-policy', 'volatile-ttl', '--protected-mode', 'no'],
      portMappings: [{ containerPort: 6379 }],
      healthCheck: { command: ['CMD', 'redis-cli', 'ping'], interval: Duration.seconds(10), retries: 3 },
      logging: logging('redis'),
    });
    const redis = service('redis', redisTask, redisSg, { cloudMap: byAddress, minHealthyPercent: 0 });

    // ---------- market-data ----------
    const serverTask = task('market-data', 1024, 2048);
    serverTask.addContainer('market-data', {
      image: ecs.ContainerImage.fromAsset(REPO, { platform }),
      portMappings: [{ containerPort: GRPC_PORT }, { containerPort: METRICS_PORT }],
      environment: {
        REDIS_URL: `redis://redis.${NAMESPACE}:6379`,
        // "spin" needs two dedicated cores. With 1 vCPU it would only burn the CPU quota and be
        // throttled, which is far worse than sleeping 10 us (IDLE_SLEEP_US).
        WAIT_STRATEGY: 'backoff',
        LOG_FORMAT: 'json',
        RUST_LOG: 'info',
      },
      healthCheck: { command: ['CMD', 'market-data', 'healthcheck'], interval: Duration.seconds(10), retries: 3 },
      stopTimeout: Duration.seconds(20),
      logging: logging('market-data'),
    });
    // The new task takes over before the old one stops.
    const server = service('market-data', serverTask, serverSg, { cloudMap: byAddress, minHealthyPercent: 100 });
    server.node.addDependency(redis);

    // ---------- Website ----------
    new Website(this, 'Website', {
      vpc,
      serviceUrl: `http://market-data.${NAMESPACE}:${METRICS_PORT}`,
      servicePort: METRICS_PORT,
      serviceSg: serverSg,
      siteDir: path.join(REPO, 'web', 'dist'),
    });

    // ---------- Prometheus + Grafana ----------
    const api = new apigw.HttpApi(this, 'PublicApi', {
      apiName: 'market-data-dashboards',
      description: 'Public, read-only Grafana dashboards',
      createDefaultStage: false,
    });
    const monitoringTask = task('monitoring', 512, 1024);
    const monitoringLogs = logging('monitoring');
    monitoringTask.addContainer('prometheus', {
      image: ecs.ContainerImage.fromAsset(path.join(REPO, 'deploy', 'prometheus'), { platform }),
      portMappings: [{ containerPort: 9090 }],
      logging: monitoringLogs,
    });
    const grafana = monitoringTask.addContainer('grafana', {
      image: ecs.ContainerImage.fromAsset(path.join(REPO, 'deploy', 'grafana'), { platform }),
      portMappings: [{ containerPort: GRAFANA_PORT }],
      environment: {
        PROMETHEUS_URL: 'http://localhost:9090', // containers of one task share localhost
        GF_SERVER_ROOT_URL: api.apiEndpoint, // for the links Grafana generates
      },
      logging: monitoringLogs,
    });
    const monitoring = service('monitoring', monitoringTask, monitoringSg, {
      minHealthyPercent: 0,
      // SRV, not A: API Gateway needs the port as well as the address.
      cloudMap: { dnsRecordType: sd.DnsRecordType.SRV, container: grafana, containerPort: GRAFANA_PORT },
    });

    // ---------- Public dashboards ----------
    const toGrafana = new HttpServiceDiscoveryIntegration('Grafana', monitoring.cloudMapService!, {
      vpcLink: new apigw.VpcLink(this, 'PublicLink', {
        vpc,
        subnets: { subnetType: ec2.SubnetType.PUBLIC },
        securityGroups: [publicLinkSg],
      }),
    });
    // An allowlist: reading, plus the two POST requests the dashboards need (queries and feature
    // flags). Everything else gets a 404 from API Gateway and never reaches Grafana.
    const { GET, POST } = apigw.HttpMethod;
    for (const [routePath, method] of [
      ['/', GET],
      ['/{proxy+}', GET],
      ['/api/ds/query', POST],
      ['/ofrep/v1/evaluate/flags', POST],
    ] as const) {
      api.addRoutes({ path: routePath, methods: [method], integration: toGrafana });
    }
    const stage = new apigw.HttpStage(this, 'PublicStage', {
      httpApi: api,
      stageName: '$default',
      autoDeploy: true,
      // For all visitors together. One open dashboard makes 2 to 4 requests per second.
      throttle: { rateLimit: 50, burstLimit: 200 },
      accessLogSettings: {
        format: AccessLogFormat.custom(
          JSON.stringify({
            time: '$context.requestTime',
            ip: '$context.identity.sourceIp',
            method: '$context.httpMethod',
            path: '$context.path',
            status: '$context.status',
            bytes: '$context.responseLength',
            requestId: '$context.requestId',
          }),
        ),
        destination: new apigw.LogGroupLogDestination(
          new logs.LogGroup(this, 'PublicAccessLogs', {
            logGroupName: '/market-data/public-access',
            retention: logs.RetentionDays.ONE_WEEK,
            removalPolicy: RemovalPolicy.DESTROY,
          }),
        ),
      },
    });

    // ---------- Reviewed cdk-nag findings ----------
    Validations.of(api).acknowledge({
      id: 'AwsSolutions-APIG4',
      reason: 'Public on purpose: read-only dashboards with public market prices, throttled.',
    });
    Validations.of(vpc).acknowledge({
      id: 'AwsSolutions-VPC7',
      reason: 'VPC flow logs cost extra; no task accepts inbound traffic from the internet.',
    });
    Validations.of(cluster).acknowledge({
      id: 'AwsSolutions-ECS4',
      reason: 'Container Insights is billed per metric; Prometheus covers this service.',
    });

    new CfnOutput(this, 'PublicUrl', { value: stage.url });
    new CfnOutput(this, 'ClusterName', { value: cluster.clusterName });
    new CfnOutput(this, 'ClientSecurityGroup', { value: clientSg.securityGroupId });
  }
}
