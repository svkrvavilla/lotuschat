use serde::{Deserialize, Serialize};
use std::fs;
use std::path::PathBuf;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChatSettings {
    #[serde(default = "default_theme")]
    pub theme: String,
    #[serde(default = "default_true")]
    pub sound_effects: bool,
    #[serde(default = "default_true")]
    pub notifications: bool,
    #[serde(default = "default_false")]
    pub start_in_demo_mode: bool,
    #[serde(default = "default_glass_translucency")]
    pub glass_translucency: u32,
    #[serde(default = "default_window_size")]
    pub window_size: (f64, f64),
}

fn default_theme() -> String {
    "visionos-warm".to_string()
}
fn default_true() -> bool {
    true
}
fn default_false() -> bool {
    false
}
fn default_glass_translucency() -> u32 {
    75
}
fn default_window_size() -> (f64, f64) {
    (1240.0, 840.0)
}

impl Default for ChatSettings {
    fn default() -> Self {
        Self {
            theme: default_theme(),
            sound_effects: true,
            notifications: true,
            start_in_demo_mode: false,
            glass_translucency: 75,
            window_size: default_window_size(),
        }
    }
}

fn get_config_path() -> PathBuf {
    if let Some(mut dir) = dirs_next().or_else(|| dirs_fallback()) {
        dir.push("Lotus");
        let _ = fs::create_dir_all(&dir);
        dir.push("lotus_chat_settings.json");
        dir
    } else {
        PathBuf::from("lotus_chat_settings.json")
    }
}

fn dirs_next() -> Option<PathBuf> {
    std::env::var_os("HOME").map(|home| PathBuf::from(home).join("Library/Application Support"))
}

fn dirs_fallback() -> Option<PathBuf> {
    Some(PathBuf::from("."))
}

pub fn load_settings() -> ChatSettings {
    let path = get_config_path();
    if let Ok(content) = fs::read_to_string(&path) {
        if let Ok(settings) = serde_json::from_str::<ChatSettings>(&content) {
            return settings;
        }
    }
    ChatSettings::default()
}

pub fn save_settings(settings: &ChatSettings) {
    let path = get_config_path();
    if let Ok(json) = serde_json::to_string_pretty(settings) {
        let _ = fs::write(path, json);
    }
}
