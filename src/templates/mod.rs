//! Web page templates for the FenicDB dashboard
//! Files in this module are loaded at compile time via include_str!

/// Dashboard HTML template with {cluster_name} and {commands_html} placeholders
pub const DASHBOARD_TEMPLATE: &str = include_str!("dashboard.html");
