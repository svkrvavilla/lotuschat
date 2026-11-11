use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct IpcMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    pub id: Option<String>,
    pub channel: String,
    #[serde(default)]
    pub args: Vec<serde_json::Value>,
}

pub fn get_initialization_script(session_token: &str) -> String {
    let script = r#"
    (function() {
      window.__lotus_session_token = "__SESSION_TOKEN_PLACEHOLDER__";
      window._ipcListeners = window._ipcListeners || {};
      window._pendingInvokes = window._pendingInvokes || {};

      // Native IPC Bridge
      window.ipcRenderer = {
        send: function(channel, ...args) {
          try {
            window.ipc.postMessage(JSON.stringify({
              type: 'send',
              channel: channel,
              args: args
            }));
          } catch(e) {
            console.error('[Lotus IPC] send failed:', e);
          }
        },
        invoke: function(channel, ...args) {
          return new Promise(function(resolve, reject) {
            const id = Math.random().toString(36).slice(2) + Date.now();
            window._pendingInvokes[id] = { resolve: resolve, reject: reject };
            try {
              window.ipc.postMessage(JSON.stringify({
                type: 'invoke',
                id: id,
                channel: channel,
                args: args
              }));
            } catch(e) {
              reject(e);
            }
          });
        },
        on: function(channel, callback) {
          if (!window._ipcListeners[channel]) {
            window._ipcListeners[channel] = [];
          }
          window._ipcListeners[channel].push(callback);
        },
        off: function(channel, callback) {
          if (window._ipcListeners[channel]) {
            window._ipcListeners[channel] = window._ipcListeners[channel].filter(cb => cb !== callback);
          }
        }
      };

      window.__lotus_emit_event = function(channel, data) {
        if (window._ipcListeners && window._ipcListeners[channel]) {
          window._ipcListeners[channel].forEach(function(cb) {
            try { cb(data); } catch(err) { console.error('[Lotus IPC handler err]', err); }
          });
        }
      };

      window.__lotus_resolve_invoke = function(id, result, error) {
        if (window._pendingInvokes && window._pendingInvokes[id]) {
          if (error) {
            window._pendingInvokes[id].reject(new Error(error));
          } else {
            window._pendingInvokes[id].resolve(result);
          }
          delete window._pendingInvokes[id];
        }
      };

      console.log("[Lotus IPC] VisionOS Liquid Glass IPC Bridge Ready.");
    })();
    "#;

    script.replace("__SESSION_TOKEN_PLACEHOLDER__", session_token)
}
