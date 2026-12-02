const COMMANDS: &[&str] = &[
    "start",
    "stop",
    "restart",
    "kill",
    "status",
    "readiness",
    "list",
    "stop_all",
    "create",
    "remove",
    "reload",
    "logs",
    "clear_logs",
    "metrics",
    "history",
    "clear_history",
    "reload_config",
    "enable",
    "disable",
    "state",
    "states",
    "shared_services",
    "shared_service",
];

#[allow(dead_code)]
#[derive(schemars::JsonSchema)]
#[schemars(rename = "ServiceScope")]
struct ServiceScopeSchema {
    /// Service id or `*`.
    id: String,
}

fn main() {
    tauri_plugin::Builder::new(COMMANDS)
        .global_scope_schema(schemars::schema_for!(ServiceScopeSchema))
        .build();

    // Tauri's test binaries need a manifest that activates Common-Controls v6;
    // without it the Windows loader fails on TaskDialogIndirect.
    #[cfg(windows)]
    embed_resource::compile_for_tests("windows/test.rc", embed_resource::NONE)
        .manifest_required()
        .unwrap();
}
