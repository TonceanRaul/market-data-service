import * as path from 'node:path';
import { CfnOutput, Duration, RemovalPolicy, Stack, Validations } from 'aws-cdk-lib';
import * as cloudfront from 'aws-cdk-lib/aws-cloudfront';
import * as origins from 'aws-cdk-lib/aws-cloudfront-origins';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as s3deploy from 'aws-cdk-lib/aws-s3-deployment';
import { Construct } from 'constructs';

export interface WebsiteProps {
  readonly vpc: ec2.IVpc;
  /** Address of the service's HTTP port inside the VPC. */
  readonly serviceUrl: string;
  readonly servicePort: number;
  readonly serviceSg: ec2.SecurityGroup;
  /** The built site (web/dist). */
  readonly siteDir: string;
}

/**
 * The public website.
 *
 *   browser ── CloudFront ─┬─ /*      S3 (private bucket)
 *                          └─ /api/*  Lambda in the VPC ── market-data:9100
 *
 * CloudFront caches the live data for 1 second, so the number of visitors hardly matters to the service. Why a
 * Lambda: CloudFront and API Gateway can only reach a Fargate task through a load balancer (about USD 20 a
 * month) or an SRV record, and this service's one DNS registration is an A record, for gRPC and Prometheus.
 */
export class Website extends Construct {
  constructor(scope: Construct, id: string, props: WebsiteProps) {
    super(scope, id);
    const stack = Stack.of(this);

    // ---------- Live data ----------
    const apiSg = new ec2.SecurityGroup(this, 'ApiSg', {
      vpc: props.vpc,
      description: 'Website Lambda: may only reach market-data',
      allowAllOutbound: false,
    });
    apiSg.addEgressRule(props.serviceSg, ec2.Port.tcp(props.servicePort), 'market-data');
    props.serviceSg.addIngressRule(apiSg, ec2.Port.tcp(props.servicePort), 'Website');

    const logGroup = new logs.LogGroup(this, 'ApiLogs', {
      logGroupName: '/market-data/site-api',
      retention: logs.RetentionDays.ONE_WEEK,
      removalPolicy: RemovalPolicy.DESTROY,
    });
    const role = new iam.Role(this, 'ApiRole', {
      assumedBy: new iam.ServicePrincipal('lambda.amazonaws.com'),
      description: 'market-data website Lambda: its own logs and network interfaces',
      // For the network interface in the VPC. CDK adds it only to roles that it creates itself.
      managedPolicies: [iam.ManagedPolicy.fromAwsManagedPolicyName('service-role/AWSLambdaVPCAccessExecutionRole')],
    });
    role.addToPolicy(
      new iam.PolicyStatement({
        actions: ['logs:CreateLogStream', 'logs:PutLogEvents'],
        resources: [`${logGroup.logGroupArn}:*`],
      }),
    );
    const api = new lambda.Function(this, 'Api', {
      functionName: 'market-data-site-api',
      description: 'Passes the website requests on to market-data',
      runtime: lambda.Runtime.NODEJS_26_X,
      architecture: lambda.Architecture.ARM_64,
      handler: 'index.handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '..', 'lambda', 'site-api')),
      environment: { SERVICE_URL: props.serviceUrl },
      memorySize: 256,
      timeout: Duration.seconds(6),
      role,
      logGroup,
      vpc: props.vpc,
      vpcSubnets: { subnetType: ec2.SubnetType.PUBLIC },
      allowPublicSubnet: true, // it needs no internet access, only the VPC
      securityGroups: [apiSg],
    });
    // Only this CloudFront distribution may call it (AWS_IAM plus Origin Access Control).
    const apiUrl = api.addFunctionUrl({ authType: lambda.FunctionUrlAuthType.AWS_IAM });

    // ---------- Site ----------
    const bucket = new s3.Bucket(this, 'Bucket', {
      blockPublicAccess: s3.BlockPublicAccess.BLOCK_ALL,
      encryption: s3.BucketEncryption.S3_MANAGED,
      enforceSSL: true,
      removalPolicy: RemovalPolicy.DESTROY, // only build output, rebuilt on every deployment
      autoDeleteObjects: true,
    });
    const headers = new cloudfront.ResponseHeadersPolicy(this, 'Headers', {
      responseHeadersPolicyName: 'market-data-site',
      securityHeadersBehavior: {
        contentSecurityPolicy: {
          override: true,
          contentSecurityPolicy:
            "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; " +
            "base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
        },
        strictTransportSecurity: { override: true, accessControlMaxAge: Duration.days(365) },
        contentTypeOptions: { override: true },
        referrerPolicy: {
          override: true,
          referrerPolicy: cloudfront.HeadersReferrerPolicy.STRICT_ORIGIN_WHEN_CROSS_ORIGIN,
        },
      },
    });
    const common = {
      viewerProtocolPolicy: cloudfront.ViewerProtocolPolicy.REDIRECT_TO_HTTPS,
      responseHeadersPolicy: headers,
      compress: true,
    };
    const distribution = new cloudfront.Distribution(this, 'Distribution', {
      comment: 'market-data website',
      defaultRootObject: 'index.html',
      priceClass: cloudfront.PriceClass.PRICE_CLASS_100,
      httpVersion: cloudfront.HttpVersion.HTTP2_AND_3,
      // Ask again soon after a failure, so the page notices when the service is back.
      errorResponses: [502, 503, 504].map((httpStatus) => ({ httpStatus, ttl: Duration.seconds(5) })),
      defaultBehavior: {
        ...common,
        origin: origins.S3BucketOrigin.withOriginAccessControl(bucket),
        cachePolicy: cloudfront.CachePolicy.CACHING_OPTIMIZED,
      },
      additionalBehaviors: {
        '/api/*': {
          ...common,
          origin: origins.FunctionUrlOrigin.withOriginAccessControl(apiUrl),
          // As long as the service says (1 or 5 seconds). Query strings are ignored: they can't bypass the cache.
          cachePolicy: new cloudfront.CachePolicy(this, 'ApiCache', {
            cachePolicyName: 'market-data-site-api',
            minTtl: Duration.seconds(0),
            defaultTtl: Duration.seconds(1),
            maxTtl: Duration.seconds(10),
            enableAcceptEncodingGzip: true,
            enableAcceptEncodingBrotli: true,
          }),
        },
      },
    });
    new s3deploy.BucketDeployment(this, 'Deploy', {
      sources: [s3deploy.Source.asset(props.siteDir)],
      destinationBucket: bucket,
      distribution,
      distributionPaths: ['/*'],
    });

    // ---------- Reviewed cdk-nag findings ----------
    Validations.of(distribution).acknowledge(
      { id: 'AwsSolutions-CFR1', reason: 'A public demo: no country needs to be blocked.' },
      { id: 'AwsSolutions-CFR2', reason: 'WAF costs over USD 5 a month; caching and the Lambda concurrency limit bound abuse.' },
      { id: 'AwsSolutions-CFR3', reason: 'Access logs cost extra and would record visitors; not needed for a demo.' },
      { id: 'AwsSolutions-CFR4', reason: 'Without a custom domain, CloudFront does not allow raising the TLS policy.' },
    );
    Validations.of(bucket).acknowledge({
      id: 'AwsSolutions-S1',
      reason: 'Holds only the public site, readable only through CloudFront.',
    });
    Validations.of(role).acknowledge(
      { id: 'AwsSolutions-IAM4', reason: 'AWSLambdaVPCAccessExecutionRole: network interfaces cannot be scoped further.' },
      { id: 'AwsSolutions-IAM5', reason: 'The log streams of its own log group.' },
    );
    for (const child of stack.node.children) {
      if (/^Custom::(CDKBucketDeployment|S3AutoDeleteObjects)/.test(child.node.id)) {
        Validations.of(child).acknowledge(
          { id: 'AwsSolutions-IAM4', reason: 'Helper Lambda managed by CDK.' },
          { id: 'AwsSolutions-IAM5', reason: 'Helper Lambda managed by CDK: limited to the asset and site buckets.' },
          { id: 'AwsSolutions-L1', reason: 'Helper Lambda managed by CDK, which also chooses its runtime.' },
        );
      }
    }

    new CfnOutput(stack, 'SiteUrl', { value: `https://${distribution.distributionDomainName}` });
  }
}
