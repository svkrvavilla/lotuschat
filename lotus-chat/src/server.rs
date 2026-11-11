use std::fs::File;
use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use tiny_http::{Header, Response, Server, StatusCode};

pub struct HttpServer {
    port: u16,
    session_token: String,
    media_dir: PathBuf,
}

impl HttpServer {
    /// Binds the single well-known port. Failure means another Lotus Chat
    /// instance (or another app) already owns it — callers treat that as
    /// "already running". The port doubles as the single-instance lock and
    /// keeps the webview origin stable for localStorage.
    pub fn start(app_root: PathBuf) -> Option<Self> {
        let server = match Server::http("127.0.0.1:26471") {
            Ok(s) => s,
            Err(_) => return None,
        };
        let port = server.server_addr().to_ip().map(|a| a.port()).unwrap_or(26471);
        let session_token = format!("{:x}{:x}", rand_u64(), rand_u64());

        let media_dir = dirs::home_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join(".lotus_chat")
            .join("media");
        let _ = std::fs::create_dir_all(&media_dir);

        let root_arc = Arc::new(app_root);
        let media_arc = Arc::new(media_dir.clone());
        let _token_arc = Arc::new(session_token.clone());

        thread::spawn(move || {
            for request in server.incoming_requests() {
                let url_str = request.url().to_string();
                let path_part = url_str.split('?').next().unwrap_or("/");

                let relative_path = if path_part == "/" || path_part == "/index.html" {
                    "index.html"
                } else {
                    path_part.trim_start_matches('/')
                };

                // Decrypted media cache: /media/<filename> served from the
                // session media dir. Filename is sanitized against traversal.
                if let Some(name) = relative_path.strip_prefix("media/") {
                    let safe = name.replace('\\', "/").rsplit('/').next().unwrap_or("").to_string();
                    if !safe.is_empty() && !safe.contains("..") {
                        let media_file = media_arc.join(&safe);
                        if media_file.exists() {
                            if let Ok(f) = File::open(&media_file) {
                                let mime = mime_guess::from_path(&media_file)
                                    .first_or_octet_stream()
                                    .to_string();
                                let header_content_type = Header::from_bytes(
                                    &b"Content-Type"[..],
                                    mime.as_bytes(),
                                )
                                .unwrap();
                                let response = Response::from_file(f)
                                    .with_header(header_content_type)
                                    .with_status_code(StatusCode(200));
                                let _ = request.respond(response);
                                continue;
                            }
                        }
                    }
                    let _ = request.respond(
                        Response::from_string("404 Not Found").with_status_code(StatusCode(404)),
                    );
                    continue;
                }

                let target_file = root_arc.join(relative_path);

                if target_file.exists() && target_file.is_file() {
                    let mime = mime_guess::from_path(&target_file)
                        .first_or_octet_stream()
                        .to_string();

                    if let Ok(mut f) = File::open(&target_file) {
                        let mut buffer = Vec::new();
                        if f.read_to_end(&mut buffer).is_ok() {
                            let header_content_type = Header::from_bytes(
                                &b"Content-Type"[..],
                                mime.as_bytes(),
                            ).unwrap();
                            let header_cors = Header::from_bytes(
                                &b"Access-Control-Allow-Origin"[..],
                                &b"*"[..],
                            ).unwrap();

                            let response = Response::from_data(buffer)
                                .with_header(header_content_type)
                                .with_header(header_cors)
                                .with_status_code(StatusCode(200));

                            let _ = request.respond(response);
                            continue;
                        }
                    }
                }

                // Fallback 404
                let not_found = Response::from_string("404 Not Found")
                    .with_status_code(StatusCode(404));
                let _ = request.respond(not_found);
            }
        });

        Some(Self {
            port,
            session_token,
            media_dir,
        })
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn session_token(&self) -> &str {
        &self.session_token
    }

    pub fn media_dir(&self) -> &PathBuf {
        &self.media_dir
    }
}

fn rand_u64() -> u64 {
    use std::time::SystemTime;
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos() as u64;
    nanos.wrapping_mul(6364136223846793005).wrapping_add(1)
}
