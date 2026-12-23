<#
.SYNOPSIS
  Start, stop, inspect or connect to the market data service on ECS Fargate (cluster "market-data").

.DESCRIPTION
    up      start redis, market-data and monitoring, and wait until they are stable
    down    stop them all. The stack stays; only the logs and container images still cost something (cents)
    status  desired and running tasks per service
    tunnel  forward a port to this computer until Ctrl-C (needs the AWS Session Manager plugin)
              grafana -> http://localhost:3000    prometheus -> http://localhost:9090
              grpc    -> localhost:50051

.EXAMPLE
  ./deploy/fleet.ps1 up -AwsProfile my-profile
  ./deploy/fleet.ps1 tunnel grafana -AwsProfile my-profile
#>
param(
    [Parameter(Mandatory, Position = 0)][ValidateSet("up", "down", "status", "tunnel")][string]$Action,
    [Parameter(Position = 1)][ValidateSet("grafana", "prometheus", "grpc")][string]$Target = "grafana",
    [Parameter(Mandatory)][string]$AwsProfile,
    [string]$Region = "eu-north-1",
    [string]$Cluster = "market-data"
)
$ErrorActionPreference = "Stop"
$env:AWS_PROFILE = $AwsProfile
$env:AWS_REGION = $Region
$services = "redis", "market-data", "monitoring"

function Assert-Ok([string]$What) { if ($LASTEXITCODE -ne 0) { throw "$What failed" } }

function Set-Count([int]$Count) {
    foreach ($s in $services) {
        aws ecs update-service --cluster $Cluster --service $s --desired-count $Count --query "service.serviceName" --output text | Out-Null
        Assert-Ok "update-service $s"
        Write-Host "  $s -> $Count"
    }
}

function Show-Status {
    aws ecs describe-services --cluster $Cluster --services $services `
        --query "services[].{service:serviceName,desired:desiredCount,running:runningCount,pending:pendingCount}" --output table
}

switch ($Action) {
    "up" {
        Set-Count 1
        Write-Host "  waiting until stable (a few minutes)..."
        aws ecs wait services-stable --cluster $Cluster --services $services
        Assert-Ok "waiting for the services (see the CloudWatch logs /market-data/*)"
        Show-Status
    }
    "down" { Set-Count 0; Show-Status }
    "status" { Show-Status }
    "tunnel" {
        $service, $container, $port = switch ($Target) {
            "grafana" { "monitoring", "grafana", "3000" }
            "prometheus" { "monitoring", "prometheus", "9090" }
            "grpc" { "market-data", "market-data", "50051" }
        }
        $arn = aws ecs list-tasks --cluster $Cluster --service-name $service --desired-status RUNNING --query "taskArns[0]" --output text
        Assert-Ok "list-tasks"
        if ($arn -eq "None") { throw "$service is not running: run 'fleet.ps1 up' first" }
        $runtimeId = aws ecs describe-tasks --cluster $Cluster --tasks $arn --query "tasks[0].containers[?name=='$container'].runtimeId | [0]" --output text
        Assert-Ok "describe-tasks"
        $taskId = $arn.Split("/")[-1]
        Write-Host "  $Target on localhost:$port (Ctrl-C to stop)"
        # The shorthand form avoids the quoting problems of JSON arguments in Windows PowerShell.
        aws ssm start-session --target "ecs:${Cluster}_${taskId}_${runtimeId}" `
            --document-name AWS-StartPortForwardingSession --parameters "portNumber=$port,localPortNumber=$port"
    }
}
