mock_provider "azurerm" {}

variables {
  factory_id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/demo/providers/Microsoft.DataFactory/factories/demo"
  resource_group = "demo"
  action_group_id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/demo/providers/Microsoft.Insights/actionGroups/demo"
}

run "alarm_plan" {
  command = plan
  assert {
    condition     = azurerm_monitor_metric_alert.failure.severity == 2
    error_message = "Unexpected alarm policy."
  }
}
