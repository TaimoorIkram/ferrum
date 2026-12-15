use dotenvy::dotenv;
use std::env;

pub struct EngineConfig {
    // Ferrum Essentials
    pub registry_file_path: String,
    pub log_file_path: String,
    pub debug_mode: bool,
    
    // Configurations
    pub multi_line_sql: bool,
}

impl EngineConfig {
    pub fn new() -> EngineConfig {
        dotenv().ok();

        fn get(key: &str) -> String {
            env::var(key).unwrap_or_else(|_| panic!("Missing env var: {}", key))
        }

        EngineConfig {
            registry_file_path: get("FERRUM_REGISTRY_FILE"),
            log_file_path: get("FERRUM_LOG_FILE"),
            debug_mode: get("FERRUM_DEBUG_MODE").eq("true"),            
            multi_line_sql: get("MULTI_LINE_SQL").eq("true"),

        }
    }
}
