#!/usr/bin/env node
import { App, Tags, Validations } from 'aws-cdk-lib';
import { AwsSolutionsChecks } from 'cdk-nag';
import { CiStack } from '../lib/ci-stack';
import { MarketDataStack } from '../lib/market-data-stack';

const app = new App();

// The account is not committed: it comes from your login (AWS_PROFILE), or from -c account=...
const account: unknown = app.node.tryGetContext('account') ?? process.env.CDK_DEFAULT_ACCOUNT;
if (typeof account !== 'string' || !/^\d{12}$/.test(account)) {
  throw new Error('Unknown AWS account: log in first (aws login --profile ...) or pass -c account=...');
}
const arch: unknown = app.node.tryGetContext('arch');
if (arch !== 'arm64' && arch !== 'amd64') throw new Error("Context 'arch' must be arm64 or amd64");

new MarketDataStack(app, 'MarketData', {
  env: { account, region: String(app.node.tryGetContext('region')) },
  description: 'Low-latency market data service: WebSocket feeds, gRPC, Redis, Prometheus, Grafana',
  arch,
});

// Lets GitHub Actions deploy without stored keys. Deployed by hand, once; never by the pipeline itself.
new CiStack(app, 'MarketDataCi', {
  env: { account, region: String(app.node.tryGetContext('region')) },
  description: 'GitHub Actions OIDC provider and deploy role for market-data-service',
  githubRepo: String(app.node.tryGetContext('githubRepo')),
  githubSubjectPrefix: String(app.node.tryGetContext('githubSubjectPrefix')),
  githubEnvironment: 'production',
});

Tags.of(app).add('project', 'market-data');
Tags.of(app).add('managed-by', 'cdk');

// Security rules run on every synth; a finding fails it unless fixed or acknowledged with a reason.
Validations.of(app).addPlugins(new AwsSolutionsChecks(app, { verbose: true }));
