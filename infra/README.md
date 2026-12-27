# Pipeline failure monitoring

Run from this folder with Terraform 1.9.8. The workflow checks configuration and evaluates a mock plan without cloud credentials.

```sh
terraform init -backend=false
terraform validate
terraform test
```

Set TF_VAR_factory_id to the existing ADF resource ID, TF_VAR_resource_group to the alert resource group and TF_VAR_action_group_id to an existing monitored action group. Configure the Azure subscription and identity separately. The alert observes all pipeline failures in the factory. Use an isolated factory per demo.

An operator can run `terraform plan` separately in a sandbox. This module manages monitoring only. Deployment, notification delivery and billing require an authorized cloud environment. No cloud changes run from CI.

## Recovery

1. Capture the run ID, source manifest and last successful checkpoint.
2. Inspect rejected data, duplicate keys, stage failures and permissions. Do not advance a failed checkpoint.
3. Correct the source or configuration, retry with the same immutable inputs, then compare counts and totals before releasing reports.
4. Confirm the recovery in monitoring. Test alerts with a controlled failure in a sandbox.
