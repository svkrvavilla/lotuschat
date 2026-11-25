#![allow(unexpected_cfgs, deprecated, dead_code)]

mod chat_db;
mod ipc;
mod server;
mod settings;
mod wa_backend;

use cocoa::base::{id, NO, YES};
use image::GenericImageView;
use ipc::{get_initialization_script, IpcMessage};
use muda::{Menu, MenuItem, PredefinedMenuItem};
use objc::{msg_send, sel, sel_impl};
use server::HttpServer;
use settings::{load_settings, save_settings};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tao::{
    dpi::{LogicalPosition, LogicalSize},
    event::{Event, WindowEvent},
    event_loop::{ControlFlow, EventLoop, EventLoopBuilder},
    platform::macos::WindowExtMacOS,
    window::WindowBuilder,
};
use tray_icon::{Icon as TrayIcon, TrayIconBuilder, TrayIconEvent};
use wa_backend::{WaBackendEvent, WaCommand, WaManager};
use wry::WebViewBuilder;

#[cfg(target_os = "macos")]
use objc::runtime::Class;

pub enum UserAppEvent {
    Ipc(String),
    PanelIpc(String),
    WaEvent(WaBackendEvent),
    ToggleWindow,
    TogglePanel,
    Quit,
}

fn get_app_root() -> PathBuf {
    if let Ok(exe_path) = std::env::current_exe() {
        if let Some(macos_dir) = exe_path.parent() {
            if let Some(contents_dir) = macos_dir.parent() {
                let resources_dir = contents_dir.join("Resources");
                if resources_dir.exists() {
                    return resources_dir;
                }
            }
        }
    }

    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    if cwd.join("assets").exists() {
        return cwd;
    }
    if let Some(parent) = cwd.parent() {
        if parent.join("assets").exists() {
            return parent.to_path_buf();
        }
    }
    cwd
}

fn load_tray_icon(app_root: &Path) -> Option<TrayIcon> {
    let icon_path = app_root.join("assets").join("trayTemplate.png");
    if let Ok(img) = image::open(&icon_path) {
        let (width, height) = img.dimensions();
        let rgba = img.into_rgba8().into_raw();
        TrayIcon::from_rgba(rgba, width, height).ok()
    } else {
        None
    }
}

#[cfg(target_os = "macos")]
fn show_already_running_dialog() {
    unsafe {
        let alert: id = msg_send![Class::get("NSAlert").unwrap(), alloc];
        let () = msg_send![alert, init];
        let title: id = msg_send![
            Class::get("NSString").unwrap(),
            stringWithUTF8String: b"Lotus Chat is already running\0".as_ptr()
        ];
        let info: id = msg_send![
            Class::get("NSString").unwrap(),
            stringWithUTF8String: b"Another Lotus Chat instance owns the local session.\nUse its menu-bar (tray) icon to reopen the window, or quit that instance first.\0".as_ptr()
        ];
        let () = msg_send![alert, setMessageText: title];
        let () = msg_send![alert, setInformativeText: info];
        let () = msg_send![alert, runModal];
    }
}

fn main() {
    let app_root = get_app_root();
    println!("Starting Lotus Chat — WhatsApp Client from root: {:?}", app_root);

    let mut settings = load_settings();
    let server = match HttpServer::start(app_root.clone()) {
        Some(s) => s,
        None => {
            eprintln!("[Lotus] Port 26471 already in use — another Lotus Chat instance is running.");
            #[cfg(target_os = "macos")]
            show_already_running_dialog();
            std::process::exit(0);
        }
    };
    let port = server.port();

    let event_loop: EventLoop<UserAppEvent> = EventLoopBuilder::<UserAppEvent>::with_user_event().build();
    let proxy = event_loop.create_proxy();

    // Start WhatsApp Background Protocol Engine
    let wa_manager = Arc::new(WaManager::start(proxy.clone(), server.media_dir().clone()));

    // 1. Build Main Spatial VisionOS Window
    let (win_w, win_h) = settings.window_size;
    let window = WindowBuilder::new()
        .with_title("Lotus Chat — WhatsApp")
        .with_inner_size(LogicalSize::new(win_w.max(1060.0), win_h.max(720.0)))
        .with_min_inner_size(LogicalSize::new(960.0, 680.0))
        .with_transparent(true)
        .with_decorations(false)
        .with_resizable(true)
        .with_visible(true)
        .build(&event_loop)
        .expect("Failed to create main window");

    #[cfg(target_os = "macos")]
    unsafe {
        let ns_win = window.ns_window() as id;
        let () = msg_send![ns_win, setOpaque: NO];
        let clear_color: id = msg_send![Class::get("NSColor").unwrap(), clearColor];
        let () = msg_send![ns_win, setBackgroundColor: clear_color];
        let () = msg_send![ns_win, setHasShadow: NO];
    }

    let proxy_main_ipc = proxy.clone();
    let init_script = get_initialization_script(server.session_token());
    let webview = WebViewBuilder::new()
        .with_transparent(true)
        .with_autoplay(true)
        .with_background_color((0, 0, 0, 0))
        .with_initialization_script(&init_script)
        .with_ipc_handler(move |msg| {
            let _ = proxy_main_ipc.send_event(UserAppEvent::Ipc(msg.body().clone()));
        })
        .with_url(&format!("http://127.0.0.1:{}/index.html", port))
        .build(&window)
        .expect("Failed to create main webview");

    #[cfg(target_os = "macos")]
    unsafe {
        let ns_win = window.ns_window() as id;
        let clear_color: id = msg_send![Class::get("NSColor").unwrap(), clearColor];
        let content_view: id = msg_send![ns_win, contentView];
        if !content_view.is_null() {
            let subviews: id = msg_send![content_view, subviews];
            if !subviews.is_null() {
                let count: usize = msg_send![subviews, count];
                for i in 0..count {
                    let sub: id = msg_send![subviews, objectAtIndex: i];
                    let no: id = msg_send![Class::get("NSNumber").unwrap(), numberWithBool: NO];
                    let draws_bg_key: id = msg_send![
                        Class::get("NSString").unwrap(),
                        stringWithUTF8String: b"drawsBackground\0".as_ptr()
                    ];
                    let () = msg_send![sub, setValue: no forKey: draws_bg_key];
                    let sel_under_page = sel!(setUnderPageBackgroundColor:);
                    if msg_send![sub, respondsToSelector: sel_under_page] {
                        let () = msg_send![sub, setUnderPageBackgroundColor: clear_color];
                    }
                }
            }
        }
    }

    // 2. Build OpenHoy Menu Bar Dropdown Panel Window
    let panel_w = 380.0;
    let panel_h = 560.0;
    let panel_window = WindowBuilder::new()
        .with_title("Lotus Chat — Quick Panel")
        .with_inner_size(LogicalSize::new(panel_w, panel_h))
        .with_transparent(true)
        .with_decorations(false)
        .with_resizable(false)
        .with_always_on_top(true)
        .with_visible(false)
        .build(&event_loop)
        .expect("Failed to create OpenHoy panel window");

    #[cfg(target_os = "macos")]
    unsafe {
        let ns_panel = panel_window.ns_window() as id;
        let () = msg_send![ns_panel, setOpaque: NO];
        let clear_color: id = msg_send![Class::get("NSColor").unwrap(), clearColor];
        let () = msg_send![ns_panel, setBackgroundColor: clear_color];
        let () = msg_send![ns_panel, setHasShadow: YES];
        // 101 is NSPopUpMenuWindowLevel
        let () = msg_send![ns_panel, setLevel: 101];
        // Can join all spaces and full screen auxiliary
        let behavior: u64 = 1 << 0 | 1 << 4;
        let () = msg_send![ns_panel, setCollectionBehavior: behavior];
    }

    let proxy_panel_ipc = proxy.clone();
    let panel_webview = WebViewBuilder::new()
        .with_transparent(true)
        .with_autoplay(true)
        .with_background_color((0, 0, 0, 0))
        .with_initialization_script(&init_script)
        .with_ipc_handler(move |msg| {
            let _ = proxy_panel_ipc.send_event(UserAppEvent::PanelIpc(msg.body().clone()));
        })
        .with_url(&format!("http://127.0.0.1:{}/panel.html", port))
        .build(&panel_window)
        .expect("Failed to create OpenHoy panel webview");

    #[cfg(target_os = "macos")]
    unsafe {
        let ns_panel = panel_window.ns_window() as id;
        let clear_color: id = msg_send![Class::get("NSColor").unwrap(), clearColor];
        let content_view: id = msg_send![ns_panel, contentView];
        if !content_view.is_null() {
            let subviews: id = msg_send![content_view, subviews];
            if !subviews.is_null() {
                let count: usize = msg_send![subviews, count];
                for i in 0..count {
                    let sub: id = msg_send![subviews, objectAtIndex: i];
                    let no: id = msg_send![Class::get("NSNumber").unwrap(), numberWithBool: NO];
                    let draws_bg_key: id = msg_send![
                        Class::get("NSString").unwrap(),
                        stringWithUTF8String: b"drawsBackground\0".as_ptr()
                    ];
                    let () = msg_send![sub, setValue: no forKey: draws_bg_key];
                    let sel_under_page = sel!(setUnderPageBackgroundColor:);
                    if msg_send![sub, respondsToSelector: sel_under_page] {
                        let () = msg_send![sub, setUnderPageBackgroundColor: clear_color];
                    }
                }
            }
        }
    }

    // 3. Build macOS System Tray / Status Item
    let tray_menu = Menu::new();
    let item_show = MenuItem::with_id("show_window", "Open VisionOS Window", true, None);
    let item_toggle_panel = MenuItem::with_id("toggle_panel", "Toggle Quick Chat (OpenHoy)", true, None);
    let item_relink = MenuItem::with_id("relink", "Re-link WhatsApp / Scan QR Fresh", true, None);
    let item_reload = MenuItem::with_id("reload_page", "Reload WhatsApp", true, None);
    let item_quit = MenuItem::with_id("quit", "Quit Lotus Chat", true, None);

    let _ = tray_menu.append(&item_show);
    let _ = tray_menu.append(&item_toggle_panel);
    let _ = tray_menu.append(&PredefinedMenuItem::separator());
    let _ = tray_menu.append(&item_relink);
    let _ = tray_menu.append(&item_reload);
    let _ = tray_menu.append(&PredefinedMenuItem::separator());
    let _ = tray_menu.append(&item_quit);

    let tray_icon = load_tray_icon(&app_root).and_then(|icon| {
        TrayIconBuilder::new()
            .with_menu(Box::new(tray_menu))
            .with_tooltip("Lotus Chat — WhatsApp")
            .with_icon(icon)
            .build()
            .ok()
    });

    let menu_channel = muda::MenuEvent::receiver();
    let tray_channel = TrayIconEvent::receiver();

    let mut is_main_visible = true;
    let mut is_panel_visible = false;
    let mut last_resize_save = std::time::Instant::now();

    println!("Lotus Chat running with WhatsApp Multi-Device Engine and OpenHoy menu bar panel...");

    event_loop.run(move |event, _, control_flow| {
        *control_flow = ControlFlow::Wait;

        // Handle Tray Icon Left Click -> Toggle OpenHoy Panel
        while let Ok(tray_ev) = tray_channel.try_recv() {
            if let TrayIconEvent::Click { .. } = tray_ev {
                is_panel_visible = !is_panel_visible;
                if is_panel_visible {
                    #[cfg(target_os = "macos")]
                    unsafe {
                        let mouse_loc: cocoa::foundation::NSPoint = msg_send![Class::get("NSEvent").unwrap(), mouseLocation];
                        let screen_x = mouse_loc.x as f64;
                        let pos_x = (screen_x - (panel_w / 2.0)).max(10.0);
                        let pos_y = 30.0;
                        panel_window.set_outer_position(LogicalPosition::new(pos_x, pos_y));
                    }
                    panel_window.set_visible(true);
                    panel_window.set_focus();
                } else {
                    panel_window.set_visible(false);
                }
            }
        }

        // Handle Tray Menu Items
        while let Ok(menu_event) = menu_channel.try_recv() {
            match menu_event.id.0.as_str() {
                "show_window" => {
                    window.set_visible(true);
                    window.set_focus();
                    is_main_visible = true;
                }
                "toggle_panel" => {
                    is_panel_visible = !is_panel_visible;
                    if is_panel_visible {
                        #[cfg(target_os = "macos")]
                        unsafe {
                            let mouse_loc: cocoa::foundation::NSPoint = msg_send![Class::get("NSEvent").unwrap(), mouseLocation];
                            let pos_x = (mouse_loc.x as f64 - (panel_w / 2.0)).max(10.0);
                            panel_window.set_outer_position(LogicalPosition::new(pos_x, 30.0));
                        }
                        panel_window.set_visible(true);
                        panel_window.set_focus();
                    } else {
                        panel_window.set_visible(false);
                    }
                }
                "reload_page" => {
                    let _ = webview.evaluate_script("window.location.reload();");
                    let _ = panel_webview.evaluate_script("window.location.reload();");
                }
                "relink" => {
                    let _ = wa_manager.cmd_tx.try_send(WaCommand::Relink);
                    window.set_visible(true);
                    window.set_focus();
                    is_main_visible = true;
                }
                "quit" => {
                    *control_flow = ControlFlow::Exit;
                }
                _ => {}
            }
        }

        match event {
            Event::UserEvent(user_event) => match user_event {
                UserAppEvent::WaEvent(wa_ev) => {
                    // macOS notification for live incoming messages while the
                    // window is hidden (dock/tray usage).
                    if let WaBackendEvent::NewMessage(item) = &wa_ev {
                        if !item.from_me && !is_main_visible {
                            let chat_muted = wa_manager
                                .state
                                .try_read()
                                .map(|s| {
                                    s.chats.get(&item.chat_jid).map(|c| c.muted).unwrap_or(false)
                                })
                                .unwrap_or(false);
                            if !chat_muted {
                                let body: String = item.text.chars().take(140).collect();
                                let _ = mac_notification_sys::send_notification(
                                    if item.sender_name.is_empty() { "WhatsApp" } else { &item.sender_name },
                                    None,
                                    &body,
                                    None,
                                );
                            }
                        }
                    }

                    // Dispatch to Main WebView, and send lightweight/relevant updates to OpenHoy Panel WebView
                    if let Ok(json_str) = serde_json::to_string(&wa_ev) {
                        let js = format!("if (window.__lotus_emit_event) {{ window.__lotus_emit_event('wa_event', {}); }}", json_str);
                        let _ = webview.evaluate_script(&js);

                        match &wa_ev {
                            wa_backend::WaBackendEvent::GlobalMediaList { .. }
                            | wa_backend::WaBackendEvent::CallsList(_)
                            | wa_backend::WaBackendEvent::StarredMessages(_)
                            | wa_backend::WaBackendEvent::SearchResults { .. }
                            | wa_backend::WaBackendEvent::HistoryPage { .. } => {
                                // Main-window only; skip hidden/compact menu-bar panel.
                            }
                            wa_backend::WaBackendEvent::ChatMessages { chat_jid, messages } => {
                                let start = messages.len().saturating_sub(60);
                                let panel_ev = wa_backend::WaBackendEvent::ChatMessages {
                                    chat_jid: chat_jid.clone(),
                                    messages: messages[start..].to_vec(),
                                };
                                if let Ok(p_json) = serde_json::to_string(&panel_ev) {
                                    let p_js = format!(
                                        "if (window.__lotus_emit_event) {{ window.__lotus_emit_event('wa_event', {}); }}",
                                        p_json
                                    );
                                    let _ = panel_webview.evaluate_script(&p_js);
                                }
                            }
                            _ => {
                                let _ = panel_webview.evaluate_script(&js);
                            }
                        }
                    }
                }

                UserAppEvent::ToggleWindow => {
                    is_main_visible = !is_main_visible;
                    window.set_visible(is_main_visible);
                    if is_main_visible {
                        window.set_focus();
                    }
                }

                UserAppEvent::TogglePanel => {
                    is_panel_visible = !is_panel_visible;
                    if is_panel_visible {
                        #[cfg(target_os = "macos")]
                        unsafe {
                            let mouse_loc: cocoa::foundation::NSPoint = msg_send![Class::get("NSEvent").unwrap(), mouseLocation];
                            let pos_x = (mouse_loc.x as f64 - (panel_w / 2.0)).max(10.0);
                            panel_window.set_outer_position(LogicalPosition::new(pos_x, 30.0));
                        }
                        panel_window.set_visible(true);
                        panel_window.set_focus();
                    } else {
                        panel_window.set_visible(false);
                    }
                }

                UserAppEvent::Quit => {
                    *control_flow = ControlFlow::Exit;
                }

                UserAppEvent::Ipc(json_str) | UserAppEvent::PanelIpc(json_str) => {
                    if let Ok(msg) = serde_json::from_str::<IpcMessage>(&json_str) {
                        match msg.channel.as_str() {
                            "send-message" => {
                                if let (Some(to_jid), Some(text)) = (
                                    msg.args.get(0).and_then(|v| v.as_str()),
                                    msg.args.get(1).and_then(|v| v.as_str()),
                                ) {
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::SendMessage {
                                        to_jid: to_jid.to_string(),
                                        text: text.to_string(),
                                    });
                                }
                            }
                            "get-chats" => {
                                println!("[Lotus IPC] Received get-chats");
                                let _ = wa_manager.cmd_tx.try_send(WaCommand::GetChats);
                            }
                            "get-messages" => {
                                if let Some(chat_jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::GetMessages {
                                        chat_jid: chat_jid.to_string(),
                                    });
                                }
                            }
                            "get-contacts" => {
                                let _ = wa_manager.cmd_tx.try_send(WaCommand::GetContacts);
                            }
                            "get-statuses" => {
                                let _ = wa_manager.cmd_tx.try_send(WaCommand::GetStatuses);
                            }
                            "get-starred-messages" => {
                                let _ = wa_manager.cmd_tx.try_send(WaCommand::GetStarredMessages);
                            }
                            "get-calls" => {
                                let _ = wa_manager.cmd_tx.try_send(WaCommand::GetCalls);
                            }
                            "get-global-media" => {
                                let kind = msg
                                    .args
                                    .get(0)
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("media")
                                    .to_string();
                                let _ = wa_manager
                                    .cmd_tx
                                    .try_send(WaCommand::GetGlobalMedia { kind });
                            }
                            "resync-app-state" => {
                                let _ = wa_manager.cmd_tx.try_send(WaCommand::ResyncAppState);
                            }
                            "search-messages" => {
                                if let Some(query) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::SearchMessages {
                                        query: query.to_string(),
                                    });
                                }
                            }
                            "new-chat" => {
                                if let Some(phone) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let name = msg.args.get(1).and_then(|v| v.as_str()).unwrap_or("").to_string();
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::NewChat {
                                        phone: phone.to_string(),
                                        name,
                                    });
                                }
                            }
                            "pair-code" => {
                                if let Some(phone) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::RequestPairCode {
                                        phone: phone.to_string(),
                                    });
                                }
                            }
                            "send-reaction" => {
                                if let Some(chat_jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let arg = |i: usize| {
                                        msg.args
                                            .get(i)
                                            .and_then(|v| v.as_str())
                                            .unwrap_or("")
                                            .to_string()
                                    };
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::SendReaction {
                                        chat_jid: chat_jid.to_string(),
                                        msg_id: arg(1),
                                        from_me: msg.args.get(2).and_then(|v| v.as_bool()).unwrap_or(false),
                                        sender_jid: arg(3),
                                        emoji: arg(4),
                                    });
                                }
                            }
                            "revoke-message" => {
                                if let (Some(chat_jid), Some(msg_id)) = (
                                    msg.args.get(0).and_then(|v| v.as_str()),
                                    msg.args.get(1).and_then(|v| v.as_str()),
                                ) {
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::RevokeMessage {
                                        chat_jid: chat_jid.to_string(),
                                        msg_id: msg_id.to_string(),
                                    });
                                }
                            }
                            "edit-message" => {
                                if let (Some(chat_jid), Some(msg_id)) = (
                                    msg.args.get(0).and_then(|v| v.as_str()),
                                    msg.args.get(1).and_then(|v| v.as_str()),
                                ) {
                                    let new_text = msg.args.get(2).and_then(|v| v.as_str()).unwrap_or("").to_string();
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::EditMessage {
                                        chat_jid: chat_jid.to_string(),
                                        msg_id: msg_id.to_string(),
                                        new_text,
                                    });
                                }
                            }
                            "post-status" => {
                                let text = msg.args.get(0).and_then(|v| v.as_str()).unwrap_or("").to_string();
                                let _ = wa_manager.cmd_tx.try_send(WaCommand::PostTextStatus { text });
                            }
                            "send-sticker" => {
                                if let Some(chat_jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let data_b64 = msg.args.get(1).and_then(|v| v.as_str()).unwrap_or("").to_string();
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::SendSticker {
                                        chat_jid: chat_jid.to_string(),
                                        data_b64,
                                    });
                                }
                            }
                            "export-chat" => {
                                if let Some(chat_jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::ExportChat {
                                        chat_jid: chat_jid.to_string(),
                                    });
                                }
                            }
                            "send-reply" => {
                                if let Some(chat_jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let arg = |i: usize| {
                                        msg.args
                                            .get(i)
                                            .and_then(|v| v.as_str())
                                            .unwrap_or("")
                                            .to_string()
                                    };
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::SendReply {
                                        chat_jid: chat_jid.to_string(),
                                        text: arg(1),
                                        reply_to_msg_id: arg(2),
                                        reply_from_me: msg.args.get(3).and_then(|v| v.as_bool()).unwrap_or(false),
                                        reply_sender_jid: arg(4),
                                    });
                                }
                            }
                            "mute-chat" => {
                                if let Some(chat_jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::MuteChat {
                                        chat_jid: chat_jid.to_string(),
                                        muted: msg.args.get(1).and_then(|v| v.as_bool()).unwrap_or(true),
                                    });
                                }
                            }
                            "archive-chat" => {
                                if let Some(chat_jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::ArchiveChat {
                                        chat_jid: chat_jid.to_string(),
                                        archived: msg.args.get(1).and_then(|v| v.as_bool()).unwrap_or(true),
                                    });
                                }
                            }
                            "mark-unread" => {
                                if let Some(chat_jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::MarkUnread {
                                        chat_jid: chat_jid.to_string(),
                                    });
                                }
                            }
                            "delete-chat-server" => {
                                if let Some(chat_jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::DeleteChatServer {
                                        chat_jid: chat_jid.to_string(),
                                    });
                                }
                            }
                            "star-message" => {
                                if let Some(chat_jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let arg = |i: usize| {
                                        msg.args
                                            .get(i)
                                            .and_then(|v| v.as_str())
                                            .unwrap_or("")
                                            .to_string()
                                    };
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::StarMessage {
                                        chat_jid: chat_jid.to_string(),
                                        msg_id: arg(1),
                                        from_me: msg.args.get(2).and_then(|v| v.as_bool()).unwrap_or(false),
                                        sender_jid: arg(3),
                                        starred: msg.args.get(4).and_then(|v| v.as_bool()).unwrap_or(true),
                                    });
                                }
                            }
                            "forward-message" => {
                                if let (Some(to), Some(from)) = (
                                    msg.args.get(0).and_then(|v| v.as_str()),
                                    msg.args.get(1).and_then(|v| v.as_str()),
                                ) {
                                    let msg_id = msg.args.get(2).and_then(|v| v.as_str()).unwrap_or("").to_string();
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::ForwardMessage {
                                        to_chat: to.to_string(),
                                        from_chat: from.to_string(),
                                        msg_id,
                                    });
                                }
                            }
                            "fetch-history-page" => {
                                if let Some(chat_jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let oldest_id = msg.args.get(1).and_then(|v| v.as_str()).unwrap_or("").to_string();
                                    let oldest_from_me = msg.args.get(2).and_then(|v| v.as_bool()).unwrap_or(false);
                                    let oldest_ts = msg.args.get(3).and_then(|v| v.as_i64()).unwrap_or(0);
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::FetchHistoryPage {
                                        chat_jid: chat_jid.to_string(),
                                        oldest_id,
                                        oldest_from_me,
                                        oldest_ts,
                                    });
                                }
                            }
                            "create-poll" => {
                                if let Some(chat_jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let name = msg.args.get(1).and_then(|v| v.as_str()).unwrap_or("").to_string();
                                    let options_csv = msg.args.get(2).and_then(|v| v.as_str()).unwrap_or("").to_string();
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::CreatePoll {
                                        chat_jid: chat_jid.to_string(),
                                        name,
                                        options_csv,
                                    });
                                }
                            }
                            "create-group" => {
                                let name = msg.args.get(0).and_then(|v| v.as_str()).unwrap_or("").to_string();
                                let participants_csv = msg.args.get(1).and_then(|v| v.as_str()).unwrap_or("").to_string();
                                let _ = wa_manager.cmd_tx.try_send(WaCommand::CreateGroup {
                                    name,
                                    participants_csv,
                                });
                            }
                            "set-about" => {
                                let text = msg.args.get(0).and_then(|v| v.as_str()).unwrap_or("").to_string();
                                let _ = wa_manager.cmd_tx.try_send(WaCommand::SetAbout { text });
                            }
                            "send-media" => {
                                if let Some(chat_jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let arg = |i: usize| {
                                        msg.args
                                            .get(i)
                                            .and_then(|v| v.as_str())
                                            .unwrap_or("")
                                            .to_string()
                                    };
                                    let duration = msg.args.get(6).and_then(|v| v.as_u64()).unwrap_or(0) as u32;
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::SendMedia {
                                        chat_jid: chat_jid.to_string(),
                                        data_b64: arg(1),
                                        mime: arg(2),
                                        file_name: arg(3),
                                        caption: arg(4),
                                        kind: arg(5),
                                        duration,
                                    });
                                }
                            }
                            "mark-read" => {
                                if let Some(chat_jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::MarkRead {
                                        chat_jid: chat_jid.to_string(),
                                    });
                                }
                            }
                            "send-typing" => {
                                if let (Some(chat_jid), Some(state)) = (
                                    msg.args.get(0).and_then(|v| v.as_str()),
                                    msg.args.get(1).and_then(|v| v.as_str()),
                                ) {
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::SendTyping {
                                        chat_jid: chat_jid.to_string(),
                                        state: state.to_string(),
                                    });
                                }
                            }
                            "subscribe-presence" => {
                                if let Some(jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::PresenceSubscribe {
                                        jid: jid.to_string(),
                                    });
                                }
                            }
                            "unsubscribe-presence" => {
                                if let Some(jid) = msg.args.get(0).and_then(|v| v.as_str()) {
                                    let _ = wa_manager.cmd_tx.try_send(WaCommand::PresenceUnsubscribe {
                                        jid: jid.to_string(),
                                    });
                                }
                            }
                            "relink" => {
                                let _ = wa_manager.cmd_tx.try_send(WaCommand::Relink);
                            }
                            "open-main-window" => {
                                window.set_visible(true);
                                window.set_focus();
                                is_main_visible = true;
                                panel_window.set_visible(false);
                                is_panel_visible = false;
                            }
                            "toggle-panel" => {
                                is_panel_visible = !is_panel_visible;
                                if is_panel_visible {
                                    #[cfg(target_os = "macos")]
                                    unsafe {
                                        let mouse_loc: cocoa::foundation::NSPoint = msg_send![Class::get("NSEvent").unwrap(), mouseLocation];
                                        let pos_x = (mouse_loc.x as f64 - (panel_w / 2.0)).max(10.0);
                                        panel_window.set_outer_position(LogicalPosition::new(pos_x, 30.0));
                                    }
                                    panel_window.set_visible(true);
                                    panel_window.set_focus();
                                } else {
                                    panel_window.set_visible(false);
                                }
                            }
                            "hide-panel" => {
                                panel_window.set_visible(false);
                                is_panel_visible = false;
                            }
                            "window-start-drag" => {
                                #[cfg(target_os = "macos")]
                                unsafe {
                                    let ns_win = window.ns_window() as id;
                                    let ns_app: id = msg_send![Class::get("NSApplication").unwrap(), sharedApplication];
                                    let current_event: id = msg_send![ns_app, currentEvent];
                                    if !current_event.is_null() {
                                        let () = msg_send![ns_win, performWindowDragWithEvent: current_event];
                                    }
                                }
                            }
                            "window-minimize" => {
                                window.set_minimized(true);
                            }
                            "window-maximize" => {
                                window.set_maximized(!window.is_maximized());
                            }
                            "window-close" => {
                                window.set_visible(false);
                                is_main_visible = false;
                            }
                            "set-badge" => {
                                if let Some(val) = msg.args.get(0).and_then(|v| v.as_u64()) {
                                    let count = val as usize;
                                    if let Some(ref tray) = tray_icon {
                                        let tooltip = if count > 0 {
                                            format!("Lotus Chat ({} unread)", count)
                                        } else {
                                            "Lotus Chat — WhatsApp".to_string()
                                        };
                                        let _ = tray.set_tooltip(Some(tooltip));
                                    }
                                    #[cfg(target_os = "macos")]
                                    unsafe {
                                        let ns_app: id = msg_send![Class::get("NSApplication").unwrap(), sharedApplication];
                                        let dock_tile: id = msg_send![ns_app, dockTile];
                                        let badge_str = if count > 0 {
                                            format!("{}", count)
                                        } else {
                                            "".to_string()
                                        };
                                        if let Ok(c_str) = std::ffi::CString::new(badge_str) {
                                            let ns_str: id = msg_send![
                                                Class::get("NSString").unwrap(),
                                                stringWithUTF8String: c_str.as_ptr()
                                            ];
                                            let () = msg_send![dock_tile, setBadgeLabel: ns_str];
                                        }
                                    }
                                }
                            }
                            "save-settings" => {
                                if let Some(val) = msg.args.get(0) {
                                    if let Ok(updated) = serde_json::from_value::<settings::ChatSettings>(val.clone()) {
                                        save_settings(&updated);
                                    }
                                }
                            }
                            "log-js-error" => {
                                let msg_txt = msg.args.get(0).and_then(|v| v.as_str()).unwrap_or("unknown");
                                eprintln!("[Lotus WebView JS Error] {}", msg_txt);
                            }
                            _ => {}
                        }
                    }
                }
            },

            Event::WindowEvent { window_id, event: WindowEvent::Resized(size), .. } => {
                // Persist main-window size (throttled) so restarts restore the last size.
                if window_id == window.id() && last_resize_save.elapsed() >= std::time::Duration::from_millis(600) {
                    let scale = window.scale_factor();
                    let logical_w = size.width as f64 / scale;
                    let logical_h = size.height as f64 / scale;
                    if logical_w > 100.0 && logical_h > 100.0 {
                        settings.window_size = (logical_w, logical_h);
                        save_settings(&settings);
                        last_resize_save = std::time::Instant::now();
                    }
                }
            }

            Event::WindowEvent { window_id, event: WindowEvent::CloseRequested, .. } => {
                if window_id == window.id() {
                    window.set_visible(false);
                    is_main_visible = false;
                } else if window_id == panel_window.id() {
                    panel_window.set_visible(false);
                    is_panel_visible = false;
                }
            }

            _ => {}
        }
    });
}
