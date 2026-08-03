import asyncio
import json
import os
import sqlite3
from datetime import datetime, timedelta
from typing import Dict, List, Optional
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, UploadFile, File, Query
from fastapi.responses import HTMLResponse, FileResponse
from pydantic import BaseModel
import uvicorn

app = FastAPI()

DEFAULT_ROOMS = [
    "Tambayan 1", "Tambayan 2", "Tambayan 3", "Tambayan 4", 
    "Tambayan 5", "Tambayan 6", "Tambayan 7", "Tambayan 8", 
    "Tambayan 9", "Tambayan 25", "Gamers 1", "Kulitan 1", 
    "Temptation 7", "-KFU-", "-FIST-", "-BOMB-"
]
MAX_ROOM_CAPACITY = 20
SOUNDS_DIR = "static_sounds"
USERS_BACKUP_FILE = "users_backup.json"
os.makedirs(SOUNDS_DIR, exist_ok=True)

def backup_users_to_json():
    try:
        conn = sqlite3.connect("chat_users.db")
        cursor = conn.cursor()
        cursor.execute("SELECT username, email, password, nickname, first_nickname, avatar, role, banned_until, status_msg, created_at FROM users")
        rows = cursor.fetchall()
        conn.close()
        
        users_list = []
        for r in rows:
            users_list.append({
                "username": r[0],
                "email": r[1],
                "password": r[2],
                "nickname": r[3],
                "first_nickname": r[4],
                "avatar": r[5],
                "role": r[6],
                "banned_until": r[7],
                "status_msg": r[8],
                "created_at": r[9]
            })
            
        with open(USERS_BACKUP_FILE, "w", encoding="utf-8") as f:
            json.dump(users_list, f, indent=4)
    except Exception as e:
        print("Error backing up users:", e)

def restore_users_from_json_if_needed():
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("SELECT COUNT(*) FROM users")
    count = cursor.fetchone()[0]
    conn.close()
    
    if count == 0 and os.path.exists(USERS_BACKUP_FILE):
        try:
            with open(USERS_BACKUP_FILE, "r", encoding="utf-8") as f:
                users_list = json.load(f)
                
            conn = sqlite3.connect("chat_users.db")
            cursor = conn.cursor()
            for u in users_list:
                cursor.execute("""
                    INSERT OR IGNORE INTO users (username, email, password, nickname, first_nickname, avatar, role, banned_until, status_msg, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    u.get("username"), u.get("email"), u.get("password"), 
                    u.get("nickname"), u.get("first_nickname"), u.get("avatar"), 
                    u.get("role"), u.get("banned_until"), u.get("status_msg"), u.get("created_at")
                ))
            conn.commit()
            conn.close()
            print("Users successfully restored from users_backup.json!")
        except Exception as e:
            print("Error restoring users from backup:", e)

def init_db():
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            email TEXT UNIQUE,
            password TEXT,
            username TEXT UNIQUE,
            nickname TEXT,
            first_nickname TEXT,
            avatar TEXT,
            role TEXT,
            banned_until TEXT,
            status_msg TEXT,
            created_at TEXT
        )
    """)
    
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS rooms (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            room_name TEXT UNIQUE,
            welcome_msg TEXT
        )
    """)
    
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS room_messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            room TEXT,
            sender TEXT,
            message TEXT,
            timestamp TEXT
        )
    """)

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS private_messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sender TEXT,
            recipient TEXT,
            message TEXT,
            timestamp TEXT,
            is_read INTEGER DEFAULT 0
        )
    """)

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS buddies (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT,
            buddy_username TEXT,
            UNIQUE(username, buddy_username)
        )
    """)
    
    cursor.execute("PRAGMA table_info(users);")
    columns = [col[1] for col in cursor.fetchall()]    
    if 'first_nickname' not in columns:
        cursor.execute("ALTER TABLE users ADD COLUMN first_nickname TEXT;")
    if 'status_msg' not in columns:
        cursor.execute("ALTER TABLE users ADD COLUMN status_msg TEXT;")
    if 'created_at' not in columns:
        cursor.execute("ALTER TABLE users ADD COLUMN created_at TEXT;")

    for r in DEFAULT_ROOMS:
        cursor.execute("INSERT OR IGNORE INTO rooms (room_name, welcome_msg) VALUES (?, ?)", 
                       (r, f"Welcome to {r} room in Wuzzap!"))

    conn.commit()
    conn.close()
    
    restore_users_from_json_if_needed()
    backup_users_to_json()

init_db()

class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[WebSocket, dict] = {}
        self.rooms: Dict[str, Dict[WebSocket, dict]] = {}
        self.user_last_active: Dict[WebSocket, datetime] = {}

    async def connect(self, websocket: WebSocket, username: str, room: str, nickname_override: str = None) -> bool:
        await websocket.accept()
        try:
            conn = sqlite3.connect("chat_users.db")
            cursor = conn.cursor()
            cursor.execute("SELECT id, nickname, role, avatar, status_msg, created_at FROM users WHERE username = ?", (username,))
            row = cursor.fetchone()
            conn.close()
            if row:
                user_id, db_nickname, role, avatar, status_msg, created_at = row
            else:
                user_id, db_nickname, role, avatar, status_msg, created_at = None, username, "Member", f"https://api.dicebear.com/7.x/bottts/svg?seed={username}", "Active", datetime.now().strftime("%Y-%m-%d")
        except:
            user_id, db_nickname, role, avatar, status_msg, created_at = None, username, "Member", f"https://api.dicebear.com/7.x/bottts/svg?seed={username}", "Active", datetime.now().strftime("%Y-%m-%d")

        final_nickname = nickname_override if nickname_override else db_nickname

        current_occupants = len(self.rooms.get(room, {}))
        if current_occupants >= MAX_ROOM_CAPACITY and role not in ["Admin", "Mod"]:
            await websocket.send_json({"type": "system", "text": f"This room is currently full ({current_occupants}/{MAX_ROOM_CAPACITY})."})
            await websocket.close()
            return False

        is_new_user = True
        for sock, info in self.active_connections.items():
            if info["username"] == username:
                if info["room"] == room:
                    is_new_user = False
                else:
                    old_room = info["room"]
                    if old_room in self.rooms and sock in self.rooms[old_room]:
                        del self.rooms[old_room][sock]

        self.active_connections[websocket] = {
            "username": username,
            "nickname": final_nickname,
            "room": room,
            "role": role,
            "user_id": user_id,
            "avatar": avatar,
            "status_msg": status_msg,
            "created_at": created_at
        }
        self.user_last_active[websocket] = datetime.now()

        if room not in self.rooms:
            self.rooms[room] = {}
        
        self.rooms[room][websocket] = self.active_connections[websocket]

        await self.broadcast_room_users(room)
        await self.broadcast_global_room_status()
        await broadcast_global_buddies_presence()
        return is_new_user

    def disconnect(self, websocket: WebSocket):
        info = self.active_connections.pop(websocket, None)
        self.user_last_active.pop(websocket, None)
        
        if not info:
            return None, None, False

        room = info["room"]
        nickname = info["nickname"]
        should_announce = True

        if room in self.rooms and websocket in self.rooms[room]:
            del self.rooms[room][websocket]

        for sock, active_info in self.active_connections.items():
            if active_info["username"] == info["username"]:
                should_announce = False
                break

        return room, nickname, should_announce

    async def broadcast_to_room(self, room: str, message: dict):
        if room in self.rooms:
            for sock in list(self.rooms[room].keys()):
                try:
                    await sock.send_json(message)
                except:
                    pass

    async def broadcast_room_users(self, room: str):
        if room in self.rooms:
            user_list = [{
                "username": info["username"],
                "nickname": info["nickname"], 
                "role": info["role"],
                "avatar": info["avatar"],
                "status_msg": info["status_msg"],
                "created_at": info["created_at"]
            } for info in self.rooms[room].values()]
            message = {"type": "room_users", "users": user_list}
            for sock in list(self.rooms[room].keys()):
                try:
                    await sock.send_json(message)
                except:
                    pass

    async def broadcast_global_room_status(self):
        room_counts = {room: len(socks) for room, socks in self.rooms.items() if room}
        message = {"type": "room_status", "counts": room_counts}
        for sock in list(self.active_connections.keys()):
            try:
                await sock.send_json(message)
            except:
                pass

manager = ConnectionManager()

async def broadcast_global_buddies_presence():
    online_usernames = {info["username"] for info in manager.active_connections.values()}
    for sock, info in manager.active_connections.items():
        try:
            uname = info["username"]
            conn = sqlite3.connect("chat_users.db")
            cursor = conn.cursor()
            cursor.execute("SELECT buddy_username FROM buddies WHERE username = ?", (uname,))
            buddies = [row[0] for row in cursor.fetchall()]
            conn.close()

            buddy_data = []
            for b in buddies:
                conn = sqlite3.connect("chat_users.db")
                cursor = conn.cursor()
                cursor.execute("SELECT nickname, avatar, status_msg FROM users WHERE username = ?", (b,))
                b_row = cursor.fetchone()
                conn.close()
                if b_row:
                    is_online = b in online_usernames
                    buddy_data.append({
                        "username": b,
                        "nickname": b_row[0],
                        "avatar": b_row[1],
                        "status_msg": b_row[2],
                        "online": is_online
                    })
            await sock.send_json({"type": "buddies_list", "buddies": buddy_data})
        except:
            pass

@app.get("/", response_class=HTMLResponse)
async def get_frontend():
    return """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
    <title>Wuzzap Messenger & Chatrooms</title>
    <style>
        :root {
            --bg-main: #121212;
            --bg-sidebar: #181b19;
            --bg-header: #181b19;
            --bg-box: #181b19;
            --bg-input: #121413;
            --bg-msg: #1f2421;
            --border-color: #26332b;
            --input-border: #2a362e;
            --text-main: #e0e0e0;
            --text-muted: #9ca3af;
            --text-white: #ffffff;
            --accent-green: #2ecc71;
            --accent-hover: #27ae60;
            --shadow-color: rgba(0,0,0,0.5);
            --whisper-bg: rgba(155, 89, 182, 0.15);
            --whisper-text: #d7bde2;
            --whisper-border: rgba(155, 89, 182, 0.3);
        }

        [data-theme="light"] {
            --bg-main: #ffffff;
            --bg-sidebar: #f0f0f0;
            --bg-header: #3a6ea5;
            --bg-box: #ffffff;
            --bg-input: #ffffff;
            --bg-msg: #f9f9f9;
            --border-color: #cccccc;
            --input-border: #7f9db9;
            --text-main: #000000;
            --text-muted: #555555;
            --text-white: #000000;
            --accent-green: #000080;
            --accent-hover: #0000ff;
            --shadow-color: rgba(0,0,0,0.15);
            --whisper-bg: rgba(255, 0, 0, 0.08);
            --whisper-text: #cc0000;
            --whisper-border: rgba(255, 0, 0, 0.25);
        }

        [data-theme="pink"] {
            --bg-main: #fff0f5;
            --bg-sidebar: #ffe4e1;
            --bg-header: #ffc0cb;
            --bg-box: #ffe4e1;
            --bg-input: #ffffff;
            --bg-msg: #ffb6c1;
            --border-color: #ffb6c1;
            --input-border: #ff91a4;
            --text-main: #5a2a3a;
            --text-muted: #8c525c;
            --text-white: #4a1525;
            --accent-green: #ff1493;
            --accent-hover: #db0073;
            --shadow-color: rgba(255, 105, 180, 0.2);
            --whisper-bg: rgba(255, 0, 0, 0.08);
            --whisper-text: #cc0000;
            --whisper-border: rgba(255, 0, 0, 0.25);
        }

        * { box-sizing: border-box; margin: 0; padding: 0; font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; }
        body { background-color: var(--bg-main); color: var(--text-main); height: 100vh; display: flex; flex-direction: column; overflow: hidden; width: 100%; transition: background 0.3s, color 0.3s; }
        
        .screen { display: none; width: 100%; height: 100%; flex-direction: column; }
        .screen.active { display: flex; }
        
        .auth-card-wrapper { margin: auto; width: 90%; max-width: 420px; display: flex; flex-direction: column; gap: 15px; }
        .auth-top-box { background: var(--bg-box); border: 1px solid var(--border-color); border-radius: 16px; padding: 25px; text-align: center; box-shadow: 0 8px 25px var(--shadow-color); }
        .auth-top-box h2 { color: var(--text-white); font-size: 22px; margin-top: 10px; }
        .auth-top-box p { color: var(--text-muted); font-size: 13px; margin-top: 5px; }
        
        .auth-main-box { background: var(--bg-box); border: 1px solid var(--border-color); border-radius: 16px; padding: 25px; box-shadow: 0 8px 25px var(--shadow-color); text-align: center; }
        .auth-main-box input { width: 100%; padding: 14px 15px; margin-bottom: 15px; background: var(--bg-input); border: 1px solid var(--input-border); border-radius: 10px; color: var(--text-white); font-size: 15px; outline: none; }
        .auth-main-box input:focus { border-color: var(--accent-green); }
        
        .btn-green { width: 100%; padding: 14px; background: var(--accent-green); color: #fff; border: none; border-radius: 10px; font-size: 16px; font-weight: bold; cursor: pointer; transition: background 0.2s; }
        .btn-green:hover { background: var(--accent-hover); }
        
        .auth-divider { margin: 20px 0; border-top: 1px solid var(--border-color); position: relative; }
        .auth-divider span { position: relative; top: -10px; background: var(--bg-box); padding: 0 10px; font-size: 11px; color: var(--text-muted); letter-spacing: 1px; font-weight: bold; }
        
        .toggle-link { color: var(--text-muted); font-size: 13px; margin-top: 10px; display: block; }
        .toggle-link span { color: var(--accent-green); cursor: pointer; font-weight: 600; }

        .chat-layout { display: flex; flex: 1; height: 100vh; overflow: hidden; position: relative; width: 100%; }
        .sidebar { width: 280px; background: var(--bg-sidebar); border-right: 1px solid var(--border-color); display: flex; flex-direction: column; transition: transform 0.3s ease; z-index: 10; }
        .chat-main { flex: 1; display: flex; flex-direction: column; background: var(--bg-main); height: 100%; overflow: hidden; min-width: 0; }
        
        .chat-header { padding: 12px 15px; background: var(--bg-header); border-bottom: 1px solid var(--border-color); color: var(--text-white); display: flex; justify-content: space-between; align-items: center; font-size: 18px; font-weight: bold; min-height: 55px; }
        .menu-toggle { display: none; background: none; border: none; color: var(--text-white); font-size: 22px; cursor: pointer; }
        .back-to-room-btn { display: none; background: var(--accent-green); color: #fff; border: none; padding: 6px 10px; border-radius: 6px; font-size: 12px; font-weight: bold; cursor: pointer; }

        .sidebar-section { padding: 10px; border-bottom: 1px solid var(--border-color); overflow-y: auto; max-height: 28vh; }
        .sidebar-section.collapsible-section { display: flex; flex-direction: column; }
        .room-item, .user-item, .buddy-item { padding: 8px 10px; border-radius: 6px; cursor: pointer; margin-bottom: 4px; display: flex; justify-content: space-between; align-items: center; font-size: 14px; color: var(--text-main); }
        .room-item:hover, .user-item:hover, .buddy-item:hover { background: var(--border-color); color: var(--text-white); }
        .room-item.active { background: rgba(46, 204, 113, 0.15); color: var(--accent-green); font-weight: bold; border-left: 3px solid var(--accent-green); }

        .online-indicator { width: 9px; height: 9px; border-radius: 50%; display: inline-block; margin-left: 6px; }
        .online-indicator.online { background-color: #2ecc71; box-shadow: 0 0 6px #2ecc71; }
        .online-indicator.offline { background-color: #9ca3af; }

        .messages-box { flex: 1; padding: 15px; overflow-y: auto; display: flex; flex-direction: column; gap: 10px; padding-bottom: 140px; }
        .msg { padding: 10px 14px; border-radius: 8px; max-width: 80%; word-break: break-word; font-size: 15px; line-height: 1.4; position: relative; display: flex; justify-content: space-between; align-items: flex-start; gap: 10px; }
        .msg.chat { background: var(--bg-msg); color: var(--text-white); align-self: flex-start; border: 1px solid var(--border-color); }
        
        .msg.system, .msg.sentinel { background: transparent; color: #ff4d4d; align-self: flex-start; font-style: italic; font-size: 14px; padding: 4px 0; border: none; }
        .msg.welcome { background: rgba(46, 204, 113, 0.1); color: var(--accent-green); align-self: center; border: 1px solid rgba(46, 204, 113, 0.3); }
        .msg.whisper { background: var(--whisper-bg); color: var(--whisper-text); border: 1px solid var(--whisper-border); }

        .delete-msg-btn { background: transparent; border: none; color: var(--text-muted); font-size: 14px; cursor: pointer; padding: 0 4px; display: none; }
        .msg:hover .delete-msg-btn { display: inline-block; }
        .delete-msg-btn:hover { color: #e74c3c; }

        .chat-input-area { position: sticky; bottom: 0; left: 0; width: 100%; padding: 12px 15px; background: var(--bg-header); border-top: 1px solid var(--border-color); display: flex; flex-direction: column; gap: 8px; z-index: 5; box-shadow: 0 -4px 15px var(--shadow-color); }
        .chat-input-row { display: flex; gap: 10px; align-items: flex-end; width: 100%; }
        .chat-input-area textarea { flex: 1; padding: 12px 18px; background: var(--bg-input); border: 1px solid var(--input-border); border-radius: 20px; font-size: 15px; color: var(--text-white); outline: none; resize: none; max-height: 140px; min-height: 48px; line-height: 1.4; }
        .chat-input-area button { padding: 12px 20px; background: var(--accent-green); color: #fff; border: none; border-radius: 25px; font-weight: bold; cursor: pointer; font-size: 15px; white-space: nowrap; height: 48px; display: flex; align-items: center; justify-content: center; }
        .chat-input-area button:hover { background: var(--accent-hover); }
        .emoji-btn { background: var(--border-color) !important; color: var(--accent-green) !important; font-size: 18px; padding: 0 !important; width: 48px !important; height: 48px !important; border-radius: 50% !important; flex-shrink: 0; }
        
        .mobile-quick-actions { display: none; align-items: center; justify-content: space-between; gap: 8px; width: 100%; padding-top: 4px; border-top: 1px solid rgba(255,255,255,0.08); }
        .mobile-quick-actions button { flex: 1; height: 38px; padding: 0 10px; font-size: 13px; border-radius: 8px; }

        #emoji-picker { display: none; position: absolute; bottom: 135px; left: 15px; background: var(--bg-box); border: 1px solid var(--border-color); border-radius: 12px; padding: 12px; grid-template-columns: repeat(6, 1fr); gap: 8px; z-index: 20; box-shadow: 0 5px 20px var(--shadow-color); }
        .emoji-item { background: var(--bg-main); border: none; border-radius: 6px; padding: 10px; font-size: 20px; cursor: pointer; text-align: center; }
        .emoji-item:hover { background: var(--accent-green); }

        #admin-modal, #inbox-modal { display: none; position: fixed; top: 0; left: 0; width: 100%; height: 100%; background: rgba(0,0,0,0.85); z-index: 250; justify-content: center; align-items: center; }
        .admin-content, .inbox-content { background: var(--bg-box); border: 1px solid var(--border-color); border-radius: 12px; width: 95%; max-width: 900px; max-height: 85vh; padding: 25px; display: flex; flex-direction: column; gap: 15px; overflow-y: auto; color: var(--text-main); }
        
        .admin-tabs { display: flex; gap: 5px; border-bottom: 1px solid var(--border-color); padding-bottom: 10px; }
        .admin-tab-btn { background: var(--bg-main); border: 1px solid var(--border-color); color: var(--text-muted); padding: 8px 16px; border-radius: 6px; cursor: pointer; font-weight: bold; font-size: 14px; }
        .admin-tab-btn.active { background: var(--accent-green); color: #fff; border-color: var(--accent-green); }
        .admin-tab-pane { display: none; flex-direction: column; gap: 15px; }
        .admin-tab-pane.active { display: flex; }

        .admin-table { width: 100%; border-collapse: collapse; margin-top: 10px; font-size: 13px; text-align: left; }
        .admin-table th, .admin-table td { padding: 10px; border-bottom: 1px solid var(--border-color); }
        .admin-table th { color: var(--accent-green); }

        #user-action-modal { display: none; position: fixed; top: 0; left: 0; width: 100%; height: 100%; background: rgba(0,0,0,0.7); z-index: 150; justify-content: center; align-items: center; }
        .user-action-content { background: var(--bg-box); border: 1px solid var(--border-color); border-radius: 12px; width: 90%; max-width: 340px; padding: 20px; display: flex; flex-direction: column; gap: 12px; text-align: center; color: var(--text-main); }
        .user-action-content img { width: 70px; height: 70px; border-radius: 50%; margin: 0 auto; background: var(--bg-main); border: 2px solid var(--accent-green); }
        .user-action-content h4 { color: var(--accent-green); font-size: 18px; }
        .action-btn { width: 100%; padding: 12px; border: none; border-radius: 8px; font-weight: bold; cursor: pointer; font-size: 14px; }
        .btn-profile { background: #374151; color: #fff; }
        .btn-whisper { background: #9b59b6; color: #fff; }
        .btn-pm { background: #3b82f6; color: #fff; }
        .btn-buddy { background: #2563eb; color: #fff; }
        .btn-kick { background: #f39c12; color: #fff; }
        .btn-ban { background: #e74c3c; color: #fff; }
        .btn-cancel { background: var(--border-color); color: var(--text-muted); }

        #profile-modal { display: none; position: fixed; top: 0; left: 0; width: 100%; height: 100%; background: rgba(0,0,0,0.8); z-index: 200; justify-content: center; align-items: center; }
        .profile-content { background: var(--bg-box); border: 1px solid var(--border-color); border-radius: 12px; width: 90%; max-width: 360px; padding: 25px; text-align: center; display: flex; flex-direction: column; gap: 15px; color: var(--text-main); }
        .profile-content img { width: 80px; height: 80px; border-radius: 50%; margin: 0 auto; border: 2px solid var(--accent-green); background: var(--bg-main); }
        .profile-content input, .profile-content textarea { width: 100%; padding: 10px; background: var(--bg-input); border: 1px solid var(--input-border); border-radius: 8px; color: var(--text-white); font-size: 14px; outline: none; }

        @media (max-width: 768px) {
            .sidebar { position: absolute; height: 100%; transform: translateX(-100%); }
            .sidebar.open { transform: translateX(0); }
            .menu-toggle { display: block; }
            .back-to-room-btn { display: block; }
            .msg { max-width: 90%; }
            input, select, button, textarea { font-size: 16px; }
            .chat-input-area textarea {
                min-height: 48px;
                padding: 10px 14px;
            }
            .desktop-inbox-btn { display: none !important; }
            .mobile-quick-actions { display: flex; }
        }
    </style>
</head>
<body data-theme="dark">

    <div id="login-screen" class="screen active">
        <div class="auth-card-wrapper">
            <div class="auth-top-box">
                <div style="margin-bottom: 10px;">
                    <img src="https://i.postimg.cc/CMmpyHZz/wuzzap-sm.png" alt="Wuzzap Logo" style="width: 160px; height: 160px; border-radius: 50%; background: var(--accent-green); padding: 5px; border: 2px solid var(--accent-hover);">
                </div>
                <h2>Welcome Back</h2>
                <p>Sign in and continue chatting with your buddies.</p>
            </div>
            <div class="auth-main-box">
                <div id="login-error" style="color: #e74c3c; margin-bottom: 12px; font-size: 13px;"></div>
                <input type="text" id="login-username" placeholder="Username">
                <input type="password" id="login-password" placeholder="Password">
                
                <div style="display: flex; align-items: center; gap: 8px; margin-bottom: 15px; font-size: 13px; color: var(--text-muted); text-align: left;">
                    <input type="checkbox" id="remember-me" style="width: auto; margin-bottom: 0;">
                    <label for="remember-me" style="cursor: pointer;">Remember me</label>
                </div>

                <button class="btn-green" onclick="loginUser()">Sign In</button>
                <div class="auth-divider"><span>NEW HERE?</span></div>
                <span class="toggle-link">Don't have an account yet? <span onclick="switchScreen('register-screen')">Create one</span></span>
            </div>
        </div>
    </div>

    <div id="register-screen" class="screen">
        <div class="auth-card-wrapper">
            <div class="auth-top-box">
                <div style="margin-bottom: 10px;">
                    <img src="https://i.postimg.cc/CMmpyHZz/wuzzap-sm.png" alt="Wuzzap Logo" style="width: 160px; height: 160px; border-radius: 50%; background: var(--accent-green); padding: 5px; border: 2px solid var(--accent-hover);">
                </div>
                <h2>Create Account</h2>
                <p>Join the community and start connecting.</p>
            </div>
            <div class="auth-main-box">
                <div id="reg-error" style="color: #e74c3c; margin-bottom: 12px; font-size: 13px;"></div>
                <input type="text" id="reg-username" placeholder="Username">
                <input type="email" id="reg-email" placeholder="Email Address">
                <input type="password" id="reg-password" placeholder="Password">
                <button class="btn-green" onclick="registerUser()">Sign Up</button>
                <span class="toggle-link">Already have an account? <span onclick="switchScreen('login-screen')">Sign in</span></span>
            </div>
        </div>
    </div>

    <div id="chat-screen" class="screen">
        <div class="chat-layout">
            <div id="sidebar" class="sidebar">
                <div class="chat-header" style="border-bottom: 1px solid var(--border-color); color: var(--accent-green); display:flex; justify-content:space-between; align-items:center;">
                    <span style="display:flex; align-items:center; gap:6px;">
                        <img src="https://i.postimg.cc/CMmpyHZz/wuzzap-sm.png" style="width:50px; height:50px; border-radius:50%;"> Chat Rooms
                    </span>
                    <button class="back-to-room-btn" onclick="toggleSidebar()">← Back to Chat</button>
                </div>
                <div class="sidebar-section" id="rooms-list"></div>
                
                <div class="chat-header" style="border-bottom: 1px solid var(--border-color); font-size: 15px; color: var(--text-muted); display:flex; justify-content:space-between; align-items:center; cursor:pointer;" onclick="toggleBuddyDropdown()">
                    <span style="display:flex; align-items:center; gap:6px;">Buddy List <span id="buddy-dropdown-arrow" style="font-size:12px;">▼</span></span>
                    <button onclick="event.stopPropagation(); promptAddBuddy()" style="background:var(--accent-green); color:#fff; border:none; padding:2px 6px; border-radius:4px; font-size:11px; cursor:pointer;">+ Add</button>
                </div>
                <div class="sidebar-section collapsible-section" id="buddies-list"></div>

                <div class="chat-header" style="border-bottom: 1px solid var(--border-color); font-size: 15px; color: var(--text-muted);">Online Users</div>
                <div class="sidebar-section" id="users-list" style="flex: 1;"></div>
            </div>

            <div class="chat-main">
                <div class="chat-header">
                    <div style="display: flex; align-items: center; gap: 10px;">
                        <button class="menu-toggle" onclick="toggleSidebar()">☰</button>
                        <span id="current-room-title">Select a Room</span>
                    </div>
                    <div style="display: flex; align-items: center; gap: 12px;">
                        <button class="desktop-inbox-btn" onclick="openInboxModal()" style="background: var(--border-color); color: var(--text-white); border: none; padding: 6px 12px; border-radius: 6px; font-size: 13px; font-weight: bold; cursor: pointer; display: flex; align-items: center; gap: 5px;">
                            📥 Inbox <span id="inbox-badge" style="background: #e74c3c; color: #fff; padding: 1px 6px; border-radius: 10px; font-size: 11px; display: none;">0</span>
                        </button>
                        <button id="admin-dashboard-btn" style="display:none; background:#e74c3c; color:#fff; border:none; padding:6px 10px; border-radius:6px; font-size:13px; font-weight:bold; cursor:pointer;" onclick="openAdminDashboard()">Admin</button>
                        <select id="theme-selector" onchange="changeTheme(this.value)" style="padding: 6px 10px; background: var(--bg-input); border: 1px solid var(--input-border); border-radius: 6px; color: var(--text-main); font-size: 13px; outline: none;">
                            <option value="dark">🌙 Dark Theme</option>
                            <option value="light">☀️ Light Theme</option>
                            <option value="pink">🌸 Light Pink</option>
                        </select>
                        <div style="display: flex; align-items: center; gap: 8px; cursor: pointer;" onclick="openMyProfile()">
                            <img id="my-header-avatar" src="" style="width: 32px; height: 32px; border-radius: 50%; border: 1px solid var(--accent-green);">
                            <span id="user-display-name" style="font-size: 14px; color: var(--accent-green); font-weight: bold;"></span>
                        </div>
                        <button onclick="logoutUser()" style="background: #e74c3c; color: #fff; border: none; padding: 6px 12px; border-radius: 6px; font-size: 13px; font-weight: bold; cursor: pointer;">
                            Logout
                        </button>
                    </div>
                </div>
                
                <div id="messages-box" class="messages-box" onscroll="checkScrollPagination(event)"></div>
                
                <div class="chat-input-area">
                    <div class="chat-input-row">
                        <button class="emoji-btn" onclick="toggleEmojiPicker()" title="Emoticons">😊</button>
                        <textarea id="message-input" placeholder="Type your message here..." rows="1" oninput="autoResizeTextarea(this); saveDraft();" onkeydown="handleKeyDown(event)"></textarea>
                        <button onclick="sendMessage()">Send</button>
                    </div>
                    <div class="mobile-quick-actions">
                        <button onclick="openInboxModal()" style="background: var(--border-color); color: var(--text-white); border: none; font-weight: bold; cursor: pointer; display: flex; align-items: center; justify-content: center; gap: 5px;">
                            📥 Inbox <span id="mobile-inbox-badge" style="background: #e74c3c; color: #fff; padding: 1px 6px; border-radius: 10px; font-size: 10px; display: none;">0</span>
                        </button>
                        <button onclick="toggleSidebar()" style="background: var(--border-color); color: var(--text-white); border: none; font-weight: bold; cursor: pointer;">
                            👥 Buddies & Rooms
                        </button>
                    </div>
                    
                    <div id="emoji-picker">
                        <button class="emoji-item" onclick="insertEmoji('😊')">😊</button>
                        <button class="emoji-item" onclick="insertEmoji('😂')">😂</button>
                        <button class="emoji-item" onclick="insertEmoji('🔥')">🔥</button>
                        <button class="emoji-item" onclick="insertEmoji('👍')">👍</button>
                        <button class="emoji-item" onclick="insertEmoji('❤️')">❤️</button>
                        <button class="emoji-item" onclick="insertEmoji('😎')">😎</button>
                        <button class="emoji-item" onclick="insertEmoji('🎉')">🎉</button>
                        <button class="emoji-item" onclick="insertEmoji('😢')">😢</button>
                        <button class="emoji-item" onclick="insertEmoji('🙏')">🙏</button>
                        <button class="emoji-item" onclick="insertEmoji('✨')">✨</button>
                        <button class="emoji-item" onclick="insertEmoji('🚀')">🚀</button>
                        <button class="emoji-item" onclick="insertEmoji('👋')">👋</button>
                    </div>
                </div>
            </div>
        </div>
    </div>

    <!-- Inbox Modal for Private Messages -->
    <div id="inbox-modal">
        <div class="inbox-content">
            <h3 style="color: var(--accent-green);">Private Messages (Inbox)</h3>
            <p style="font-size: 13px; color: var(--text-muted);">Direct inbox messages sent to you.</p>
            <div id="inbox-messages-container" style="background: var(--bg-main); border: 1px solid var(--border-color); border-radius: 8px; height: 250px; overflow-y: auto; padding: 12px; display: flex; flex-direction: column; gap: 8px;"></div>
            <div style="display: flex; gap: 10px; align-items: center; margin-top: 5px;">
                <input type="text" id="pm-recipient-input" placeholder="Recipient username..." style="width: 150px; padding: 10px; background: var(--bg-input); border: 1px solid var(--input-border); border-radius: 8px; color: var(--text-white); font-size: 14px; outline: none; margin: 0;">
                <input type="text" id="pm-message-input" placeholder="Type direct message..." style="flex: 1; padding: 10px; background: var(--bg-input); border: 1px solid var(--input-border); border-radius: 8px; color: var(--text-white); font-size: 14px; outline: none; margin: 0;" onkeydown="if(event.key==='Enter') sendPrivateMessage()">
                <button class="btn-green" onclick="sendPrivateMessage()" style="width: auto; height: auto; padding: 10px 20px;">Send PM</button>
            </div>
            <button class="action-btn btn-cancel" onclick="closeInboxModal()" style="margin-top: 10px;">Close Inbox</button>
        </div>
    </div>

    <!-- Admin Dashboard Modal with Separated Tabs -->
    <div id="admin-modal">
        <div class="admin-content">
            <h3 style="color: var(--accent-green);">Admin Dashboard</h3>
            <p style="font-size: 13px; color: var(--text-muted);">Manage chat rooms, messages, user registrations, and privileges.</p>
            
            <div class="admin-tabs">
                <button class="admin-tab-btn active" onclick="switchAdminTab('tab-rooms-messages')">Manage Room and Message</button>
                <button class="admin-tab-btn" onclick="switchAdminTab('tab-user-registrations')">Manage User Registrations</button>
            </div>

            <div id="tab-rooms-messages" class="admin-tab-pane active">
                <div style="background: var(--bg-main); padding: 15px; border-radius: 8px; border: 1px solid var(--border-color); display: flex; flex-direction: column; gap: 10px;">
                    <h4 style="color: var(--text-white); font-size: 14px;">Room Management (Add / Delete Rooms)</h4>
                    <div style="display: flex; gap: 10px; align-items: center;">
                        <input type="text" id="new-room-name-input" placeholder="Enter new room name..." style="flex: 1; padding: 8px; background: var(--bg-input); border: 1px solid var(--input-border); border-radius: 6px; color: var(--text-white); outline: none; margin: 0;">
                        <button class="btn-green" onclick="adminCreateRoom()" style="padding: 8px 15px; font-size: 13px; width: auto; height: auto;">Add Room</button>
                    </div>
                    <div id="admin-rooms-list-container" style="max-height: 120px; overflow-y: auto; display: flex; flex-direction: column; gap: 4px; margin-top: 5px;"></div>
                </div>

                <div style="background: var(--bg-main); padding: 15px; border-radius: 8px; border: 1px solid var(--border-color); display: flex; flex-direction: column; gap: 10px;">
                    <div style="display: flex; justify-content: space-between; align-items: center;">
                        <h4 style="color: var(--text-white); font-size: 14px; margin: 0;">Saved Conversations per Room</h4>
                        <button onclick="adminClearCurrentRoomMessages()" style="background: #e74c3c; color: #fff; border: none; padding: 5px 10px; border-radius: 6px; font-size: 12px; font-weight: bold; cursor: pointer;">Clear Room Messages</button>
                    </div>
                    <div style="display: flex; gap: 10px; align-items: center;">
                        <select id="admin-room-picker" onchange="loadAdminRoomLogs()" style="flex: 1; padding: 8px; background: var(--bg-input); border: 1px solid var(--input-border); border-radius: 6px; color: var(--text-white);"></select>
                    </div>
                    <div id="admin-room-logs-box" style="background: var(--bg-input); border: 1px solid var(--border-color); border-radius: 6px; height: 150px; overflow-y: auto; padding: 10px; font-size: 13px; color: var(--text-main);"></div>
                </div>

                <div style="background: var(--bg-main); padding: 15px; border-radius: 8px; border: 1px solid var(--border-color); display: flex; flex-direction: column; gap: 10px;">
                    <h4 style="color: var(--text-white); font-size: 14px;">Customize Notification Sounds (.wav)</h4>
                    <div style="display: flex; gap: 10px; align-items: center; flex-wrap: wrap;">
                        <div style="flex: 1; min-width: 200px;">
                            <label style="font-size: 12px; color: var(--text-muted); display: block; margin-bottom: 4px;">Message Sound:</label>
                            <input type="file" id="sound-msg-file" accept=".wav" style="font-size: 12px; color: var(--text-white);">
                        </div>
                        <button class="btn-green" onclick="uploadSound('msg')" style="padding: 8px 12px; font-size: 13px; width: auto; height: auto; margin-top: 18px;">Upload Msg</button>
                    </div>
                    <div style="display: flex; gap: 10px; align-items: center; flex-wrap: wrap;">
                        <div style="flex: 1; min-width: 200px;">
                            <label style="font-size: 12px; color: var(--text-muted); display: block; margin-bottom: 4px;">System / Sentinel Sound:</label>
                            <input type="file" id="sound-sys-file" accept=".wav" style="font-size: 12px; color: var(--text-white);">
                        </div>
                        <button class="btn-green" onclick="uploadSound('sys')" style="padding: 8px 12px; font-size: 13px; width: auto; height: auto; margin-top: 18px;">Upload Sys</button>
                    </div>
                </div>
            </div>

            <div id="tab-user-registrations" class="admin-tab-pane">
                <h4 style="color: var(--text-white); font-size: 14px;">Registered User Accounts Database</h4>
                <div style="overflow-x: auto;">
                    <table class="admin-table">
                        <thead>
                            <tr>
                                <th>Username</th>
                                <th>Email</th>
                                <th>Current Nickname</th>
                                <th>Registered Date</th>
                                <th>Role / Privileges</th>
                                <th>Ban Status</th>
                                <th>Actions</th>
                            </tr>
                        </thead>
                        <tbody id="admin-users-tbody"></tbody>
                    </table>
                </div>
            </div>

            <button class="action-btn btn-cancel" onclick="closeAdminDashboard()" style="margin-top: 10px;">Close</button>
        </div>
    </div>

    <div id="user-action-modal">
        <div class="user-action-content">
            <img id="modal-user-avatar" src="">
            <h4 id="modal-target-name">Username</h4>
            <p id="modal-target-status" style="font-size: 13px; color: var(--text-muted); font-style: italic;"></p>
            <button class="action-btn btn-profile" onclick="viewTargetProfile()">View Profile</button>
            <button class="action-btn btn-whisper" id="modal-whisper-btn" onclick="actionWhisper()">Send Room Whisper</button>
            <button class="action-btn btn-pm" id="modal-pm-btn" onclick="actionInboxPM()">Send Inbox PM</button>
            <button class="action-btn btn-buddy" id="modal-buddy-btn" onclick="actionAddBuddy()">Add as Buddy</button>
            <div id="mod-action-buttons" style="display:none; flex-direction:column; gap:8px;">
                <button class="action-btn btn-kick" onclick="actionKick()">Kick from Room</button>
                <button class="action-btn btn-ban" onclick="actionBan()">Ban User (24 Hours)</button>
            </div>
            <button class="action-btn btn-cancel" onclick="closeUserModal()">Close</button>
        </div>
    </div>

    <div id="profile-modal">
        <div class="profile-content">
            <h3 style="color: var(--accent-green);">User Profile</h3>
            <img id="profile-view-avatar" src="">
            <div style="text-align: left; font-size: 13px; display: flex; flex-direction: column; gap: 8px;">
                <div><b>Username:</b> <span id="profile-username"></span></div>
                <div><b>Nickname:</b> <span id="profile-nickname"></span></div>
                <div><b>Role:</b> <span id="profile-role"></span></div>
                <div><b>Registration Date:</b> <span id="profile-created"></span></div>
                <div><b>Status Message:</b></div>
                <textarea id="profile-status-input" rows="2" placeholder="What's on your mind?"></textarea>
                <div><b>Avatar URL:</b></div>
                <input type="text" id="profile-avatar-input" placeholder="https://...">
            </div>
            <div style="display: flex; gap: 10px; margin-top: 5px;">
                <button class="btn-green" id="save-profile-btn" onclick="saveProfile()" style="flex: 1; padding: 10px;">Save</button>
                <button class="action-btn btn-cancel" onclick="closeProfileModal()" style="flex: 1;">Close</button>
            </div>
        </div>
    </div>

    <script>
        let ws = null;
        let currentUser = null;
        let currentRoom = "Tambayan 7";
        let currentNickname = null;
        let messageLimit = 50;
        let isLoadingHistory = false;
        let selectedTargetUser = null;
        let roomOccupancy = {};

        function changeTheme(themeName) {
            document.body.setAttribute('data-theme', themeName);
            localStorage.setItem('uzzap_theme', themeName);
            document.getElementById('theme-selector').value = themeName;
        }

        window.addEventListener('DOMContentLoaded', () => {
            const savedTheme = localStorage.getItem('uzzap_theme') || 'dark';
            changeTheme(savedTheme);

            const savedUsername = localStorage.getItem('saved_username');
            if(savedUsername) {
                document.getElementById('login-username').value = savedUsername;
                document.getElementById('remember-me').checked = true;
            }
        });

        function toggleBuddyDropdown() {
            const list = document.getElementById('buddies-list');
            const arrow = document.getElementById('buddy-dropdown-arrow');
            if (list.style.display === 'none') {
                list.style.display = 'flex';
                arrow.innerText = '▼';
            } else {
                list.style.display = 'none';
                arrow.innerText = '▶';
            }
        }

        function autoResizeTextarea(textarea) {
            textarea.style.height = 'auto';
            textarea.style.height = (textarea.scrollHeight) + 'px';
        }

        function playNotificationSound(type = 'msg') {
            const soundUrl = type === 'sys' ? '/static_sounds/sys_sound.wav' : '/static_sounds/msg_sound.wav';
            const audio = new Audio(soundUrl);
            audio.play().catch(() => {
                try {
                    const audioCtx = new (window.AudioContext || window.webkitAudioContext)();
                    const osc = audioCtx.createOscillator();
                    const gain = audioCtx.createGain();
                    osc.connect(gain);
                    gain.connect(audioCtx.destination);
                    if (type === 'sys') {
                        osc.frequency.setValueAtTime(440, audioCtx.currentTime);
                        gain.gain.setValueAtTime(0.05, audioCtx.currentTime);
                        osc.start();
                        osc.stop(audioCtx.currentTime + 0.15);
                    } else {
                        osc.frequency.setValueAtTime(587.33, audioCtx.currentTime);
                        gain.gain.setValueAtTime(0.05, audioCtx.currentTime);
                        osc.start();
                        osc.stop(audioCtx.currentTime + 0.1);
                    }
                } catch(e) {}
            });
        }

        async function uploadSound(type) {
            const inputId = type === 'sys' ? 'sound-sys-file' : 'sound-msg-file';
            const fileInput = document.getElementById(inputId);
            if(fileInput.files.length === 0) {
                alert("Please select a .wav file first.");
                return;
            }
            const formData = new FormData();
            formData.append("file", fileInput.files[0]);
            formData.append("type", type);
            formData.append("admin_username", currentUser ? currentUser.username : "");

            const res = await fetch('/api/admin/upload-sound', {
                method: 'POST',
                body: formData
            });
            const data = await res.json();
            if(data.success) {
                alert("Sound uploaded successfully!");
                fileInput.value = '';
            } else {
                alert(data.message || "Failed to upload sound.");
            }
        }

        function switchScreen(screenId) {
            document.querySelectorAll('.screen').forEach(s => s.classList.remove('active'));
            document.getElementById(screenId).classList.add('active');
        }

        function switchAdminTab(tabId) {
            document.querySelectorAll('.admin-tab-pane').forEach(p => p.classList.remove('active'));
            document.querySelectorAll('.admin-tab-btn').forEach(b => b.classList.remove('active'));
            document.getElementById(tabId).classList.add('active');
            event.currentTarget.classList.add('active');
        }

        function toggleSidebar() {
            document.getElementById('sidebar').classList.toggle('open');
        }

        function toggleEmojiPicker() {
            const picker = document.getElementById('emoji-picker');
            picker.style.display = picker.style.display === 'grid' ? 'none' : 'grid';
        }

        function insertEmoji(emoji) {
            const input = document.getElementById('message-input');
            input.value += emoji;
            autoResizeTextarea(input);
            input.focus();
            document.getElementById('emoji-picker').style.display = 'none';
            saveDraft();
        }

        const DRAFT_KEY = 'uzza_msg_draft';
        function saveDraft() {
            const text = document.getElementById('message-input').value;
            localStorage.setItem(DRAFT_KEY, text);
        }

        function loadDraft() {
            const saved = localStorage.getItem(DRAFT_KEY);
            if(saved) {
                const input = document.getElementById('message-input');
                input.value = saved;
                autoResizeTextarea(input);
            }
        }

        async function loginUser() {
            const username = document.getElementById('login-username').value.trim();
            const password = document.getElementById('login-password').value;
            const rememberMe = document.getElementById('remember-me').checked;

            const res = await fetch('/api/login', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({username, password})
            });
            const data = await res.json();
            if(data.success) {
                currentUser = data;
                currentNickname = data.nickname;
                
                if (rememberMe) {
                    localStorage.setItem('saved_username', username);
                } else {
                    localStorage.removeItem('saved_username');
                }

                document.getElementById('user-display-name').innerText = data.nickname;
                document.getElementById('my-header-avatar').src = data.avatar;
                
                if(data.role === "Admin") {
                    document.getElementById('admin-dashboard-btn').style.display = 'block';
                } else {
                    document.getElementById('admin-dashboard-btn').style.display = 'none';
                }

                switchScreen('chat-screen');
                document.getElementById('current-room-title').innerText = currentRoom;
                
                loadRooms();
                loadRoomHistory(currentRoom, true);
                connectWebSocket();
                loadDraft();
                checkUnreadInbox();
            } else {
                document.getElementById('login-error').innerText = data.message;
            }
        }

        function logoutUser() {
            currentUser = null;
            if(ws) {
                ws.close();
                ws = null;
            }
            switchScreen('login-screen');
        }

        async function registerUser() {
            const username = document.getElementById('reg-username').value;
            const email = document.getElementById('reg-email').value;
            const password = document.getElementById('reg-password').value;
            const res = await fetch('/api/register', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({username, email, password})
            });
            const data = await res.json();
            if(data.success) {
                alert("Registration successful!");
                switchScreen('login-screen');
            } else {
                document.getElementById('reg-error').innerText = data.message;
            }
        }

        async function loadRooms() {
            const res = await fetch('/api/rooms');
            const data = await res.json();
            const roomsList = document.getElementById('rooms-list');
            roomsList.innerHTML = '';
            data.rooms.forEach(room => {
                const count = roomOccupancy[room] || 0;
                const div = document.createElement('div');
                div.className = `room-item ${room === currentRoom ? 'active' : ''}`;
                div.innerHTML = `<span>${room}</span> <span style="font-size:11px; color:var(--text-muted);">${count}/20</span>`;
                div.onclick = () => promptChangeRoom(room);
                roomsList.appendChild(div);
            });
        }

        function promptChangeRoom(room) {
            const newNick = prompt(`Would you like to change your nickname in room "${room}"?`, currentNickname);
            if(newNick !== null) {
                if(newNick.trim()) {
                    currentNickname = newNick.trim();
                    currentUser.nickname = currentNickname;
                    document.getElementById('user-display-name').innerText = currentNickname;
                }
                changeRoom(room);
            }
        }

        async function loadRoomHistory(room, scrollToBottom = false) {
            if(isLoadingHistory) return;
            isLoadingHistory = true;
            const res = await fetch(`/api/room-messages?room=${encodeURIComponent(room)}&limit=${messageLimit}`);
            const data = await res.json();
            const box = document.getElementById('messages-box');
            
            const prevScrollHeight = box.scrollHeight;
            box.innerHTML = '';
            
            data.messages.reverse().forEach(m => {
                appendMessageToBox(m, false);
            });

            if(scrollToBottom) {
                box.scrollTop = box.scrollHeight;
            } else {
                box.scrollTop = box.scrollHeight - prevScrollHeight;
            }
            isLoadingHistory = false;
        }

        function appendMessageToBox(m, scrollToBottom = true) {
            const box = document.getElementById('messages-box');
            const div = document.createElement('div');
            div.className = "msg chat";
            div.id = `msg-item-${m.id}`;
            
            const messageText = m.message !== undefined ? m.message : m.text;

            const contentSpan = document.createElement('span');
            contentSpan.innerHTML = `<b style="color:var(--accent-green);">${m.sender}:</b> ${messageText}`;
            div.appendChild(contentSpan);

            if (currentUser && (currentUser.role === 'Admin' || currentUser.role === 'Mod' || m.sender === currentNickname)) {
                const delBtn = document.createElement('button');
                delBtn.className = 'delete-msg-btn';
                delBtn.innerHTML = '🗑️';
                delBtn.title = 'Delete message';
                delBtn.onclick = () => deleteMessage(m.id);
                div.appendChild(delBtn);
            }

            box.appendChild(div);
            if(scrollToBottom) {
                box.scrollTop = box.scrollHeight;
            }
        }

        function deleteMessage(msgId) {
            if (confirm("Are you sure you want to delete this message?")) {
                ws.send(JSON.stringify({ type: "delete_message", message_id: msgId }));
            }
        }

        function checkScrollPagination(e) {
            const box = e.target;
            if(box.scrollTop === 0 && !isLoadingHistory) {
                messageLimit += 30;
                loadRoomHistory(currentRoom, false);
            }
        }

        function changeRoom(room) {
            currentRoom = room;
            messageLimit = 50;
            document.getElementById('current-room-title').innerText = room;
            loadRooms();
            loadRoomHistory(room, true);
            if(ws) { 
                ws.onclose = null;
                ws.close(); 
                ws = null;
            }
            connectWebSocket();
            if(window.innerWidth <= 768) { toggleSidebar(); }
        }

        function connectWebSocket() {
            if(!currentUser || !currentRoom) return;
            
            if(ws !== null) {
                ws.onclose = null;
                ws.close();
                ws = null;
            }

            const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
            ws = new WebSocket(`${protocol}//${window.location.host}/ws/${currentUser.username}/${currentRoom}?nickname=${encodeURIComponent(currentNickname)}`);

            ws.onmessage = function(event) {
                const data = JSON.parse(event.data);
                const box = document.getElementById('messages-box');
                const div = document.createElement('div');

                if(data.type === "chat") {
                    appendMessageToBox(data, true);
                    playNotificationSound('msg');
                    return;
                } else if(data.type === "message_deleted") {
                    const msgEl = document.getElementById(`msg-item-${data.message_id}`);
                    if(msgEl) {
                        msgEl.remove();
                    }
                    return;
                } else if(data.type === "system") {
                    div.className = "msg system";
                    div.innerText = data.text;
                    playNotificationSound('sys');
                } else if(data.type === "welcome_bot") {
                    div.className = "msg welcome";
                    div.innerText = data.text;
                } else if(data.type === "sentinel") {
                    div.className = "msg sentinel";
                    div.innerText = data.text;
                    playNotificationSound('sys');
                } else if(data.type === "whisper") {
                    div.className = "msg whisper";
                    div.innerHTML = `<b>[Whisper from ${data.sender}]:</b> ${data.text}`;
                    playNotificationSound('msg');
                } else if(data.type === "pm_notification") {
                    playNotificationSound('msg');
                    checkUnreadInbox();
                    return;
                } else if(data.type === "room_users") {
                    updateUsersList(data.users);
                    return;
                } else if(data.type === "buddies_list") {
                    updateBuddiesList(data.buddies);
                    return;
                } else if(data.type === "room_status") {
                    roomOccupancy = data.counts;
                    loadRooms();
                    return;
                } else if(data.type === "force_kick") {
                    alert("You have been kicked out or banned from this room.");
                    document.location.reload();
                    return;
                } else if(data.type === "room_cleared") {
                    document.getElementById('messages-box').innerHTML = '';
                    alert(data.text || "Room messages have been cleared by an admin.");
                    return;
                }

                box.appendChild(div);
                box.scrollTop = box.scrollHeight;
            };
            ws.onclose = () => setTimeout(connectWebSocket, 3000);
        }

        async function checkUnreadInbox() {
            if(!currentUser) return;
            const res = await fetch(`/api/inbox?username=${encodeURIComponent(currentUser.username)}`);
            const data = await res.json();
            if(data.success) {
                const unreadCount = data.messages.filter(m => m.is_read === 0).length;
                const badge = document.getElementById('inbox-badge');
                const mobileBadge = document.getElementById('mobile-inbox-badge');
                if(unreadCount > 0) {
                    badge.innerText = unreadCount;
                    badge.style.display = 'inline-block';
                    mobileBadge.innerText = unreadCount;
                    mobileBadge.style.display = 'inline-block';
                } else {
                    badge.style.display = 'none';
                    mobileBadge.style.display = 'none';
                }
            }
        }

        async function openInboxModal() {
            if(!currentUser) return;
            const res = await fetch(`/api/inbox?username=${encodeURIComponent(currentUser.username)}`);
            const data = await res.json();
            const container = document.getElementById('inbox-messages-container');
            container.innerHTML = '';
            if(data.success && data.messages.length > 0) {
                data.messages.forEach(m => {
                    const div = document.createElement('div');
                    div.style.cssText = "background:var(--bg-input); padding:10px; border-radius:6px; font-size:13px;";
                    div.innerHTML = `<div style="display:flex; justify-content:space-between; margin-bottom:4px;"><b style="color:var(--accent-green);">${m.sender}</b> <span style="font-size:11px; color:var(--text-muted);">${m.timestamp}</span></div><div>${m.message}</div>`;
                    container.appendChild(div);
                });
                
                await fetch('/api/inbox/read', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({username: currentUser.username})
                });
                checkUnreadInbox();
            } else {
                container.innerHTML = '<i style="color:var(--text-muted);">Your inbox is empty.</i>';
            }
            document.getElementById('inbox-modal').style.display = 'flex';
        }

        function closeInboxModal() {
            document.getElementById('inbox-modal').style.display = 'none';
        }

        async function sendPrivateMessage() {
            const recipient = document.getElementById('pm-recipient-input').value.trim();
            const message = document.getElementById('pm-message-input').value.trim();
            if(!recipient || !message) {
                alert("Please enter recipient username and message.");
                return;
            }
            const res = await fetch('/api/inbox/send', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({sender: currentUser.username, recipient: recipient, message: message})
            });
            const data = await res.json();
            if(data.success) {
                alert("Private message sent successfully to inbox!");
                document.getElementById('pm-message-input').value = '';
                document.getElementById('pm-recipient-input').value = '';
                closeInboxModal();
            } else {
                alert(data.message || "Failed to send private message.");
            }
        }

        function updateUsersList(users) {
            const list = document.getElementById('users-list');
            list.innerHTML = '';
            users.forEach(u => {
                const div = document.createElement('div');
                div.className = 'user-item';
                div.innerHTML = `<span style="display:flex; align-items:center; gap:6px;"><img src="${u.avatar}" style="width:20px; height:20px; border-radius:50%;">${u.nickname}</span> <span style="font-size:11px; color:var(--text-muted);">${u.role}</span>`;
                div.onclick = () => openUserModal(u);
                list.appendChild(div);
            });
        }

        function updateBuddiesList(buddies) {
            const list = document.getElementById('buddies-list');
            list.innerHTML = '';
            if(buddies.length === 0) {
                list.innerHTML = '<div style="font-size:12px; color:var(--text-muted); padding:4px;">No buddies added yet.</div>';
                return;
            }
            buddies.forEach(b => {
                const div = document.createElement('div');
                div.className = 'buddy-item';
                const indicatorClass = b.online ? 'online' : 'offline';
                div.innerHTML = `<span style="display:flex; align-items:center; gap:6px;"><img src="${b.avatar}" style="width:20px; height:20px; border-radius:50%;">${b.nickname}<span class="online-indicator ${indicatorClass}" title="${b.online ? 'Online' : 'Offline'}"></span></span> <button onclick="removeBuddy('${b.username}')" style="background:transparent; border:none; color:var(--text-muted); font-size:12px; cursor:pointer;" title="Remove Buddy">❌</button>`;
                list.appendChild(div);
            });
        }

        async function promptAddBuddy() {
            const buddyName = prompt("Enter username of the buddy you want to add:");
            if(buddyName && buddyName.trim()) {
                const targetUname = buddyName.trim();
                if(currentUser && targetUname === currentUser.username) {
                    alert("Account Restriction: You cannot add yourself as a buddy.");
                    return;
                }
                const res = await fetch('/api/buddies/add', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({username: currentUser.username, buddy_username: targetUname})
                });
                const data = await res.json();
                if(data.success) {
                    alert("Buddy added successfully!");
                    if(ws) ws.send(JSON.stringify({type: "refresh_status"}));
                } else {
                    alert(data.message || "Failed to add buddy.");
                }
            }
        }

        async function removeBuddy(buddyUsername) {
            if(confirm(`Remove ${buddyUsername} from your buddy list?`)) {
                const res = await fetch('/api/buddies/remove', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({username: currentUser.username, buddy_username: buddyUsername})
                });
                const data = await res.json();
                if(data.success) {
                    if(ws) ws.send(JSON.stringify({type: "refresh_status"}));
                }
            }
        }

        async function openAdminDashboard() {
            const res = await fetch('/api/admin/users?admin_username=' + encodeURIComponent(currentUser.username));
            const data = await res.json();
            if(!data.success && data.message) {
                alert(data.message);
                return;
            }
            const tbody = document.getElementById('admin-users-tbody');
            tbody.innerHTML = '';
            data.users.forEach(u => {
                const tr = document.createElement('tr');
                
                let banStatusHtml = `<span style="color:var(--text-muted); font-size:12px;">Active</span>`;
                let banActionBtn = `<button onclick="adminBanUser('${u.username}')" style="background:#e74c3c; color:#fff; border:none; padding:3px 8px; border-radius:4px; font-size:11px; cursor:pointer;">Ban (24h)</button>`;

                if(u.banned_until) {
                    try {
                        if(new Date() < new Date(u.banned_until)) {
                            banStatusHtml = `<span style="color:#e74c3c; font-size:12px; font-weight:bold;">Banned until ${u.banned_until}</span>`;
                            banActionBtn = `<button onclick="adminUnbanUser('${u.username}')" style="background:#2ecc71; color:#fff; border:none; padding:3px 8px; border-radius:4px; font-size:11px; cursor:pointer;">Unban</button>`;
                        }
                    } catch(e) {}
                }

                tr.innerHTML = `
                    <td><b>${u.username}</b></td>
                    <td>${u.email || 'N/A'}</td>
                    <td>${u.nickname}</td>
                    <td>${u.created_at || 'N/A'}</td>
                    <td>
                        <select onchange="adminUpdateRole('${u.username}', this.value)" style="background:var(--bg-input); color:var(--text-white); border:1px solid var(--input-border); border-radius:4px; padding:4px; font-size:12px;">
                            <option value="Member" ${u.role === 'Member' ? 'selected' : ''}>Member</option>
                            <option value="Mod" ${u.role === 'Mod' ? 'selected' : ''}>Mod</option>
                            <option value="Admin" ${u.role === 'Admin' ? 'selected' : ''}>Admin</option>
                        </select>
                    </td>
                    <td>${banStatusHtml}</td>
                    <td>
                        <div style="display:flex; gap:6px; align-items:center;">
                            ${banActionBtn}
                            <button onclick="adminDeleteUser('${u.username}')" style="background:#6b7280; color:#fff; border:none; padding:3px 8px; border-radius:4px; font-size:11px; cursor:pointer;">Delete</button>
                        </div>
                    </td>
                `;
                tbody.appendChild(tr);
            });

            const roomRes = await fetch('/api/rooms');
            const roomData = await roomRes.json();
            
            const adminRoomsContainer = document.getElementById('admin-rooms-list-container');
            adminRoomsContainer.innerHTML = '';
            roomData.rooms.forEach(r => {
                const rDiv = document.createElement('div');
                rDiv.style.cssText = "display:flex; justify-content:space-between; align-items:center; background:var(--bg-input); padding:6px 10px; border-radius:6px; font-size:13px; color:var(--text-main);";
                rDiv.innerHTML = `<span>${r}</span> <button onclick="adminDeleteRoom('${r}')" style="background:#e74c3c; color:#fff; border:none; padding:2px 6px; border-radius:4px; font-size:11px; cursor:pointer;">Delete</button>`;
                adminRoomsContainer.appendChild(rDiv);
            });

            const roomPicker = document.getElementById('admin-room-picker');
            roomPicker.innerHTML = '';
            roomData.rooms.forEach(r => {
                const opt = document.createElement('option');
                opt.value = r;
                opt.text = r;
                roomPicker.appendChild(opt);
            });
            if(roomData.rooms.length > 0) {
                loadAdminRoomLogs();
            }

            document.getElementById('admin-modal').style.display = 'flex';
        }

        async function adminClearCurrentRoomMessages() {
            const selectedRoom = document.getElementById('admin-room-picker').value;
            if(!selectedRoom) {
                alert("Please select a room to clear.");
                return;
            }
            if(confirm(`Are you sure you want to clear all chat messages in room "${selectedRoom}"?`)) {
                const res = await fetch('/api/admin/clear-room-messages', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({room_name: selectedRoom, admin_username: currentUser.username})
                });
                const data = await res.json();
                if(data.success) {
                    alert(`All messages in "${selectedRoom}" have been cleared!`);
                    loadAdminRoomLogs();
                    if(currentRoom === selectedRoom) {
                        document.getElementById('messages-box').innerHTML = '';
                    }
                } else {
                    alert(data.message || "Failed to clear room messages.");
                }
            }
        }

        async function adminCreateRoom() {
            const roomNameInput = document.getElementById('new-room-name-input');
            const roomName = roomNameInput.value.trim();
            if(!roomName) {
                alert("Please enter a valid room name.");
                return;
            }
            const res = await fetch('/api/admin/create-room', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({room_name: roomName, admin_username: currentUser.username})
            });
            const data = await res.json();
            if(data.success) {
                roomNameInput.value = '';
                alert("Room created successfully!");
                openAdminDashboard();
                loadRooms();
            } else {
                alert(data.message || "Failed to create room.");
            }
        }

        async function adminDeleteRoom(roomName) {
            if(confirm(`Are you sure you want to delete room "${roomName}"?`)) {
                const res = await fetch(`/api/admin/delete-room/${encodeURIComponent(roomName)}?admin_username=${encodeURIComponent(currentUser.username)}`, {method: 'DELETE'});
                const data = await res.json();
                if(data.success) {
                    openAdminDashboard();
                    loadRooms();
                } else {
                    alert(data.message || "Failed to delete room.");
                }
            }
        }

        async function loadAdminRoomLogs() {
            const room = document.getElementById('admin-room-picker').value;
            const res = await fetch(`/api/room-messages?room=${encodeURIComponent(room)}&limit=100`);
            const data = await res.json();
            const box = document.getElementById('admin-room-logs-box');
            box.innerHTML = '';
            if(data.messages.length === 0) {
                box.innerHTML = '<i>No saved conversations in this room yet.</i>';
                return;
            }
            data.messages.reverse().forEach(m => {
                const div = document.createElement('div');
                div.style.marginBottom = '4px';
                div.innerHTML = `<span style="color:var(--text-muted); font-size:11px;">[${m.timestamp || ''}]</span> <b style="color:var(--accent-green);">${m.sender}:</b> ${m.message}`;
                box.appendChild(div);
            });
        }

        async function adminUpdateRole(username, newRole) {
            const res = await fetch('/api/admin/update-role', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({username, role: newRole, admin_username: currentUser.username})
            });
            const data = await res.json();
            if(data.success) {
                alert(`Role updated successfully to ${newRole} for ${username}!`);
            } else {
                alert(data.message || "Failed to update role.");
            }
        }

        async function adminBanUser(username) {
            const hoursInput = prompt(`How many hours to ban user ${username}?`, "24");
            if(hoursInput && !isNaN(hoursInput)) {
                const res = await fetch('/api/admin/ban-user', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({username, hours: parseInt(hoursInput), admin_username: currentUser.username})
                });
                const data = await res.json();
                if(data.success) {
                    alert(`User ${username} has been banned.`);
                    openAdminDashboard();
                } else {
                    alert(data.message || "Failed to ban user.");
                }
            }
        }

        async function adminUnbanUser(username) {
            const res = await fetch('/api/admin/unban-user', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({username, admin_username: currentUser.username})
            });
            const data = await res.json();
            if(data.success) {
                alert(`User ${username} has been successfully unbanned!`);
                openAdminDashboard();
            } else {
                alert(data.message || "Failed to unban user.");
            }
        }

        function closeAdminDashboard() {
            document.getElementById('admin-modal').style.display = 'none';
        }

        async function adminDeleteUser(username) {
            if(confirm(`Are you sure you want to delete user ${username}?`)) {
                const res = await fetch(`/api/admin/delete-user/${username}?admin_username=${encodeURIComponent(currentUser.username)}`, {method: 'DELETE'});
                const data = await res.json();
                if(data.success) {
                    openAdminDashboard();
                } else {
                    alert(data.message || "Failed to delete user.");
                }
            }
        }

        function openUserModal(user) {
            selectedTargetUser = user;
            document.getElementById('modal-target-name').innerText = user.nickname;
            document.getElementById('modal-target-status').innerText = `"${user.status_msg || 'No status yet'}"`;
            document.getElementById('modal-user-avatar').src = user.avatar;
            
            const isMe = currentUser && currentUser.username === user.username;
            const whisperBtn = document.getElementById('modal-whisper-btn');
            const pmBtn = document.getElementById('modal-pm-btn');
            const buddyBtn = document.getElementById('modal-buddy-btn');
            
            if (isMe) {
                whisperBtn.style.display = 'none';
                pmBtn.style.display = 'none';
                buddyBtn.style.display = 'none';
            } else {
                whisperBtn.style.display = 'block';
                pmBtn.style.display = 'block';
                buddyBtn.style.display = 'block';
            }

            const modButtons = document.getElementById('mod-action-buttons');
            if(currentUser && (currentUser.role === "Admin" || currentUser.role === "Mod") && !isMe) {
                modButtons.style.display = 'flex';
            } else {
                modButtons.style.display = 'none';
            }
            
            document.getElementById('user-action-modal').style.display = 'flex';
        }

        function closeUserModal() {
            document.getElementById('user-action-modal').style.display = 'none';
        }

        function openMyProfile() {
            if(!currentUser) return;
            document.getElementById('profile-view-avatar').src = currentUser.avatar;
            document.getElementById('profile-username').innerText = currentUser.username;
            document.getElementById('profile-nickname').innerText = currentNickname;
            document.getElementById('profile-role').innerText = currentUser.role;
            document.getElementById('profile-created').innerText = currentUser.created_at || 'N/A';
            document.getElementById('profile-status-input').value = currentUser.status_msg || '';
            document.getElementById('profile-avatar-input').value = currentUser.avatar;
            document.getElementById('profile-status-input').disabled = false;
            document.getElementById('profile-avatar-input').disabled = false;
            document.getElementById('save-profile-btn').style.display = 'block';
            document.getElementById('profile-modal').style.display = 'flex';
        }

        function viewTargetProfile() {
            if(!selectedTargetUser) return;
            closeUserModal();
            document.getElementById('profile-view-avatar').src = selectedTargetUser.avatar;
            document.getElementById('profile-username').innerText = selectedTargetUser.username;
            document.getElementById('profile-nickname').innerText = selectedTargetUser.nickname;
            document.getElementById('profile-role').innerText = selectedTargetUser.role;
            document.getElementById('profile-created').innerText = selectedTargetUser.created_at || 'N/A';
            document.getElementById('profile-status-input').value = selectedTargetUser.status_msg || '';
            document.getElementById('profile-avatar-input').value = selectedTargetUser.avatar;
            
            const isMe = currentUser.username === selectedTargetUser.username;
            document.getElementById('profile-status-input').disabled = !isMe;
            document.getElementById('profile-avatar-input').disabled = !isMe;
            document.getElementById('save-profile-btn').style.display = isMe ? 'block' : 'none';
            
            document.getElementById('profile-modal').style.display = 'flex';
        }

        function closeProfileModal() {
            document.getElementById('profile-modal').style.display = 'none';
        }

        async function saveProfile() {
            const newStatus = document.getElementById('profile-status-input').value;
            const newAvatar = document.getElementById('profile-avatar-input').value;
            const res = await fetch('/api/update-profile', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({username: currentUser.username, status_msg: newStatus, avatar: newAvatar})
            });
            const data = await res.json();
            if(data.success) {
                currentUser.status_msg = newStatus;
                currentUser.avatar = newAvatar;
                document.getElementById('my-header-avatar').src = newAvatar;
                alert("Profile successfully updated!");
                closeProfileModal();
                if(ws) ws.send(JSON.stringify({type: "refresh_status"}));
            } else {
                alert("Failed to update profile.");
            }
        }

        function actionWhisper() {
            if(!selectedTargetUser) return;
            if(selectedTargetUser.username === currentUser.username) {
                alert("Account Restriction: You cannot send a whisper to your own account.");
                closeUserModal();
                return;
            }
            const msg = prompt(`Send a room whisper to ${selectedTargetUser.nickname}:`);
            if(msg) {
                ws.send(JSON.stringify({type: "whisper", target: selectedTargetUser.nickname, content: msg}));
            }
            closeUserModal();
        }

        function actionInboxPM() {
            if(!selectedTargetUser) return;
            if(selectedTargetUser.username === currentUser.username) {
                alert("Account Restriction: You cannot send a PM to your own account.");
                closeUserModal();
                return;
            }
            closeUserModal();
            document.getElementById('pm-recipient-input').value = selectedTargetUser.username;
            openInboxModal();
            document.getElementById('pm-message-input').focus();
        }

        async function actionAddBuddy() {
            if(!selectedTargetUser) return;
            if(selectedTargetUser.username === currentUser.username) {
                alert("Account Restriction: You cannot add yourself as a buddy.");
                closeUserModal();
                return;
            }
            const res = await fetch('/api/buddies/add', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({username: currentUser.username, buddy_username: selectedTargetUser.username})
            });
            const data = await res.json();
            if(data.success) {
                alert(`${selectedTargetUser.nickname} added to your buddy list!`);
                if(ws) ws.send(JSON.stringify({type: "refresh_status"}));
            } else {
                alert(data.message || "Failed to add buddy.");
            }
            closeUserModal();
        }

        function actionKick() {
            if(!selectedTargetUser) return;
            if(confirm(`Are you sure you want to kick ${selectedTargetUser.nickname}?`)) {
                ws.send(JSON.stringify({type: "kick_user", target: selectedTargetUser.nickname}));
            }
            closeUserModal();
        }

        function actionBan() {
            if(!selectedTargetUser) return;
            const hoursInput = prompt(`How many hours to ban ${selectedTargetUser.nickname}?`, "24");
            if(hoursInput && !isNaN(hoursInput)) {
                ws.send(JSON.stringify({type: "ban_user", target: selectedTargetUser.nickname, hours: parseInt(hoursInput)}));
            }
            closeUserModal();
        }

        function sendMessage() {
            const input = document.getElementById('message-input');
            const text = input.value.trim();
            if(!text) return;
            if(text.startsWith('/whisper ')) {
                const parts = text.replace('/whisper ', '').split(' ');
                const targetName = parts[0];
                const messageContent = parts.slice(1).join(' ');
                
                if(targetName === currentNickname || targetName === currentUser.username) {
                    alert("Account Restriction: You cannot send messages/whispers to your own account.");
                    return;
                }
                ws.send(JSON.stringify({type: "whisper", target: targetName, content: messageContent}));
            } else {
                ws.send(JSON.stringify({type: "message", content: text}));
            }
            input.value = '';
            input.style.height = 'auto';
            localStorage.removeItem(DRAFT_KEY);
            document.getElementById('emoji-picker').style.display = 'none';
        }

        function handleKeyDown(e) { 
            if(e.key === 'Enter' && !e.shiftKey) {
                e.preventDefault();
                sendMessage();
            } 
        }
    </script>
</body>
</html>
    """

def verify_admin(username: str) -> bool:
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("SELECT role FROM users WHERE username = ?", (username,))
    row = cursor.fetchone()
    conn.close()
    return row is not None and row[0] == "Admin"

def fetch_all_registered_users() -> list:
    try:
        conn = sqlite3.connect("chat_users.db")
        cursor = conn.cursor()
        cursor.execute("SELECT username, nickname, role, email, banned_until, status_msg, created_at FROM users")
        rows = cursor.fetchall()
        conn.close()
        
        users_list = []
        for r in rows:
            users_list.append({
                "username": r[0], 
                "nickname": r[1], 
                "role": r[2], 
                "email": r[3], 
                "banned_until": r[4], 
                "status_msg": r[5], 
                "created_at": r[6]
            })
        return users_list
    except Exception as e:
        print("Error fetching users from database:", e)
        return []

@app.get("/api/rooms")
async def get_rooms():
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("SELECT room_name FROM rooms")
    rows = cursor.fetchall()
    conn.close()
    return {"rooms": [r[0] for r in rows]}

class RoomCreateData(BaseModel):
    room_name: str
    admin_username: str

@app.post("/api/admin/create-room")
async def admin_create_room(data: RoomCreateData):
    if not verify_admin(data.admin_username):
        return {"success": False, "message": "Access Denied: Admin privileges required."}
    
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    try:
        cursor.execute("INSERT INTO rooms (room_name, welcome_msg) VALUES (?, ?)", 
                       (data.room_name, f"Welcome to {data.room_name} room in Uzzap!"))
        conn.commit()
    except sqlite3.IntegrityError:
        conn.close()
        return {"success": False, "message": "Room already exists."}
    conn.close()
    return {"success": True}

@app.delete("/api/admin/delete-room/{room_name}")
async def admin_delete_room(room_name: str, admin_username: str):
    if not verify_admin(admin_username):
        return {"success": False, "message": "Access Denied: Admin privileges required."}
        
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("DELETE FROM rooms WHERE room_name = ?", (room_name,))
    cursor.execute("DELETE FROM room_messages WHERE room = ?", (room_name,))
    conn.commit()
    conn.close()
    return {"success": True}

class ClearRoomMessagesData(BaseModel):
    room_name: str
    admin_username: str

@app.post("/api/admin/clear-room-messages")
async def admin_clear_room_messages(data: ClearRoomMessagesData):
    if not verify_admin(data.admin_username):
        return {"success": False, "message": "Access Denied: Admin privileges required."}
        
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("DELETE FROM room_messages WHERE room = ?", (data.room_name,))
    conn.commit()
    conn.close()

    await manager.broadcast_to_room(data.room_name, {
        "type": "room_cleared", 
        "text": f"Room messages cleared by Admin."
    })

    return {"success": True}

@app.get("/api/room-messages")
async def get_room_messages(room: str, limit: int = 50):
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("SELECT id, sender, message, timestamp FROM room_messages WHERE room = ? ORDER BY id DESC LIMIT ?", (room, limit))
    rows = cursor.fetchall()
    conn.close()
    return {"messages": [{"id": r[0], "sender": r[1], "message": r[2], "timestamp": r[3]} for r in rows]}

class SendPMData(BaseModel):
    sender: str
    recipient: str
    message: str

@app.post("/api/inbox/send")
async def send_inbox_pm(data: SendPMData):
    if data.sender == data.recipient:
        return {"success": False, "message": "You cannot send a private message to yourself."}
    
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("SELECT username FROM users WHERE username = ? OR nickname = ?", (data.recipient, data.recipient))
    row = cursor.fetchone()
    if not row:
        conn.close()
        return {"success": False, "message": "Recipient user not found."}
    
    actual_recipient = row[0]
    timestamp_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    cursor.execute("INSERT INTO private_messages (sender, recipient, message, timestamp, is_read) VALUES (?, ?, ?, ?, 0)",
                   (data.sender, actual_recipient, data.message, timestamp_str))
    conn.commit()
    conn.close()

    for sock, info in manager.active_connections.items():
        if info["username"] == actual_recipient:
            try:
                await sock.send_json({"type": "pm_notification", "sender": data.sender})
            except:
                pass

    return {"success": True}

@app.get("/api/inbox")
async def get_inbox_messages(username: str):
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("SELECT id, sender, message, timestamp, is_read FROM private_messages WHERE recipient = ? ORDER BY id DESC", (username,))
    rows = cursor.fetchall()
    conn.close()
    return {
        "success": True,
        "messages": [{"id": r[0], "sender": r[1], "message": r[2], "timestamp": r[3], "is_read": r[4]} for r in rows]
    }

class MarkReadData(BaseModel):
    username: str

@app.post("/api/inbox/read")
async def mark_inbox_read(data: MarkReadData):
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("UPDATE private_messages SET is_read = 1 WHERE recipient = ?", (data.username,))
    conn.commit()
    conn.close()
    return {"success": True}

@app.get("/api/admin/users")
async def admin_get_users(admin_username: str = Query(...)):
    if not verify_admin(admin_username):
        return {"success": False, "message": "Access Denied: Admin privileges required."}
        
    users = fetch_all_registered_users()
    return {
        "success": True,
        "users": users
    }

class RoleUpdateData(BaseModel):
    username: str
    role: str
    admin_username: str

@app.post("/api/admin/update-role")
async def admin_update_role(data: RoleUpdateData):
    if not verify_admin(data.admin_username):
        return {"success": False, "message": "Access Denied: Admin privileges required."}
        
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("UPDATE users SET role = ? WHERE username = ?", (data.role, data.username))
    conn.commit()
    conn.close()
    backup_users_to_json()
    return {"success": True}

class BanData(BaseModel):
    username: str
    hours: int
    admin_username: str

@app.post("/api/admin/ban-user")
async def admin_ban_user(data: BanData):
    if not verify_admin(data.admin_username):
        return {"success": False, "message": "Access Denied: Admin privileges required."}
        
    ban_time = datetime.now() + timedelta(hours=data.hours)
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("UPDATE users SET banned_until = ? WHERE username = ?", (ban_time.isoformat(), data.username))
    conn.commit()
    conn.close()
    backup_users_to_json()
    return {"success": True}

class UnbanData(BaseModel):
    username: str
    admin_username: str

@app.post("/api/admin/unban-user")
async def admin_unban_user(data: UnbanData):
    if not verify_admin(data.admin_username):
        return {"success": False, "message": "Access Denied: Admin privileges required."}
        
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("UPDATE users SET banned_until = NULL WHERE username = ?", (data.username,))
    conn.commit()
    conn.close()
    backup_users_to_json()
    return {"success": True}

@app.delete("/api/admin/delete-user/{username}")
async def admin_delete_user(username: str, admin_username: str):
    if not verify_admin(admin_username):
        return {"success": False, "message": "Access Denied: Admin privileges required."}
        
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("DELETE FROM users WHERE username = ?", (username,))
    conn.commit()
    conn.close()
    backup_users_to_json()
    return {"success": True}

@app.post("/api/admin/upload-sound")
async def upload_sound(file: UploadFile = File(...), type: str = "msg", admin_username: str = ""):
    if not verify_admin(admin_username):
        return {"success": False, "message": "Access Denied: Admin privileges required."}
        
    filename = "sys_sound.wav" if type == "sys" else "msg_sound.wav"
    filepath = os.path.join(SOUNDS_DIR, filename)
    content = await file.read()
    with open(filepath, "wb") as f:
        f.write(content)
    return {"success": True}

@app.get("/static_sounds/{filename}")
async def get_sound_file(filename: str):
    filepath = os.path.join(SOUNDS_DIR, filename)
    if os.path.exists(filepath):
        return FileResponse(filepath)
    raise HTTPException(status_code=404, detail="Sound file not found")

class RegisterData(BaseModel):
    username: str
    email: str
    password: str

@app.post("/api/register")
async def register(data: RegisterData):
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("SELECT id FROM users WHERE email = ? OR username = ?", (data.email, data.username))
    if cursor.fetchone():
        conn.close()
        return {"success": False, "message": "Email or username is already taken."}
    
    avatar = f"https://api.dicebear.com/7.x/bottts/svg?seed={data.username}"
    created_at = datetime.now().strftime("%Y-%m-%d %H:%M")
    cursor.execute("""
        INSERT INTO users (email, password, username, nickname, first_nickname, avatar, role, status_msg, created_at) 
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (data.email, data.password, data.username, data.username, data.username, avatar, "Member", "Chatting on Uzzap", created_at))
    conn.commit()
    conn.close()
    
    backup_users_to_json()
    return {"success": True}

class LoginData(BaseModel):
    username: str
    password: str

@app.post("/api/login")
async def login(data: LoginData):
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("SELECT id, username, nickname, avatar, role, banned_until, status_msg, created_at FROM users WHERE username = ? AND password = ?", (data.username, data.password))
    row = cursor.fetchone()
    conn.close()
    if not row:
        return {"success": False, "message": "Invalid username or password."}
    
    user_id, username, nickname, avatar, role, banned_until, status_msg, created_at = row
    if banned_until:
        try:
            if datetime.now() < datetime.fromisoformat(banned_until):
                return {"success": False, "message": f"Account is banned until {banned_until}"}
        except:
            pass

    return {
        "success": True, 
        "user_id": str(user_id), 
        "username": username, 
        "nickname": nickname, 
        "avatar": avatar, 
        "role": role, 
        "status_msg": status_msg,
        "created_at": created_at
    }

class ProfileUpdateData(BaseModel):
    username: str
    status_msg: str
    avatar: str

@app.post("/api/update-profile")
async def update_profile(data: ProfileUpdateData):
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("UPDATE users SET status_msg = ?, avatar = ? WHERE username = ?", (data.status_msg, data.avatar, data.username))
    conn.commit()
    conn.close()
    backup_users_to_json()
    await broadcast_global_buddies_presence()
    return {"success": True}

class BuddyData(BaseModel):
    username: str
    buddy_username: str

@app.post("/api/buddies/add")
async def add_buddy(data: BuddyData):
    if data.username == data.buddy_username:
        return {"success": False, "message": "Account Restriction: You cannot add yourself as a buddy."}
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("SELECT id FROM users WHERE username = ?", (data.buddy_username,))
    if not cursor.fetchone():
        conn.close()
        return {"success": False, "message": "User does not exist."}
    try:
        cursor.execute("INSERT INTO buddies (username, buddy_username) VALUES (?, ?)", (data.username, data.buddy_username))
        conn.commit()
    except sqlite3.IntegrityError:
        conn.close()
        return {"success": False, "message": "User is already in your buddy list."}
    conn.close()
    await broadcast_global_buddies_presence()
    return {"success": True}

@app.post("/api/buddies/remove")
async def remove_buddy(data: BuddyData):
    conn = sqlite3.connect("chat_users.db")
    cursor = conn.cursor()
    cursor.execute("DELETE FROM buddies WHERE username = ? AND buddy_username = ?", (data.username, data.buddy_username))
    conn.commit()
    conn.close()
    await broadcast_global_buddies_presence()
    return {"success": True}

@app.websocket("/ws/{username}/{room}")
async def websocket_endpoint(websocket: WebSocket, username: str, room: str, nickname: Optional[str] = None):
    is_new_user = await manager.connect(websocket, username, room, nickname_override=nickname)
    if is_new_user is None:
        return

    user_info = manager.active_connections[websocket]
    
    if is_new_user:
        conn = sqlite3.connect("chat_users.db")
        cursor = conn.cursor()
        cursor.execute("SELECT welcome_msg FROM rooms WHERE room_name = ?", (room,))
        w_row = cursor.fetchone()
        conn.close()
        welcome_text = w_row[0] if w_row and w_row[0] else f"Welcome to {room}, {user_info['nickname']}!"

        await manager.broadcast_to_room(room, {"type": "system", "text": f"{user_info['nickname']} joins the chat."})
        await websocket.send_json({"type": "welcome_bot", "text": welcome_text})

    try:
        while True:
            raw_data = await asyncio.wait_for(websocket.receive_text(), timeout=1800.0)
            data = json.loads(raw_data)
            msg_type = data.get("type")
            
            if msg_type == "message":
                text = data.get("content")
                timestamp_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                conn = sqlite3.connect("chat_users.db")
                cursor = conn.cursor()
                cursor.execute("INSERT INTO room_messages (room, sender, message, timestamp) VALUES (?, ?, ?, ?)",
                               (room, user_info["nickname"], text, timestamp_str))
                msg_id = cursor.lastrowid
                conn.commit()
                conn.close()
                await manager.broadcast_to_room(room, {
                    "type": "chat", 
                    "id": msg_id, 
                    "sender": user_info["nickname"], 
                    "text": text
                })

            elif msg_type == "delete_message":
                msg_id = data.get("message_id")
                conn = sqlite3.connect("chat_users.db")
                cursor = conn.cursor()
                cursor.execute("SELECT sender FROM room_messages WHERE id = ?", (msg_id,))
                row = cursor.fetchone()
                if row:
                    msg_sender = row[0]
                    if user_info["role"] in ["Admin", "Mod"] or msg_sender == user_info["nickname"]:
                        cursor.execute("DELETE FROM room_messages WHERE id = ?", (msg_id,))
                        conn.commit()
                        await manager.broadcast_to_room(room, {
                            "type": "message_deleted", 
                            "message_id": msg_id
                        })
                conn.close()

            elif msg_type == "whisper":
                target_name = data.get("target")
                text = data.get("content")
                if target_name == user_info["nickname"] or target_name == user_info["username"]:
                    await websocket.send_json({"type": "system", "text": "Account Restriction: You cannot send whispers to your own account."})
                    continue
                
                target_found = False
                for sock, info in manager.rooms.get(room, {}).items():
                    if info["nickname"] == target_name or info["username"] == target_name:
                        await sock.send_json({"type": "whisper", "sender": user_info["nickname"], "text": text})
                        target_found = True
                        break
                if target_found:
                    await websocket.send_json({"type": "whisper", "sender": f"To {target_name}", "text": text})
                else:
                    await websocket.send_json({"type": "system", "text": f"User '{target_name}' not found in this room."})

            elif msg_type == "refresh_status":
                conn = sqlite3.connect("chat_users.db")
                cursor = conn.cursor()
                cursor.execute("SELECT avatar, status_msg FROM users WHERE username = ?", (user_info["username"],))
                r = cursor.fetchone()
                conn.close()
                if r:
                    user_info["avatar"] = r[0]
                    user_info["status_msg"] = r[1]
                await manager.broadcast_room_users(room)
                await broadcast_global_buddies_presence()

            elif msg_type == "kick_user" and user_info["role"] in ["Admin", "Mod"]:
                target_name = data.get("target")
                target_socks = [s for s, inf in manager.rooms.get(room, {}).items() if inf["nickname"] == target_name]
                if target_socks:
                    await manager.broadcast_to_room(room, {"type": "sentinel", "text": "Sentinel joins the chat."})
                    await manager.broadcast_to_room(room, {"type": "sentinel", "text": f"{target_name} will be kicked out of the room."})
                    await manager.broadcast_to_room(room, {"type": "sentinel", "text": "Sentinel leaves the chat."})
                    for ts in target_socks:
                        await ts.send_json({"type": "force_kick"})

            elif msg_type == "ban_user" and user_info["role"] in ["Admin", "Mod"]:
                target_name = data.get("target")
                hours = data.get("hours", 24)
                target_socks = []
                target_uid = None
                for s, inf in manager.rooms.get(room, {}).items():
                    if inf["nickname"] == target_name:
                        target_socks.append(s)
                        target_uid = inf["user_id"]
                
                if target_uid:
                    ban_time = datetime.now() + timedelta(hours=hours)
                    conn = sqlite3.connect("chat_users.db")
                    cursor = conn.cursor()
                    cursor.execute("UPDATE users SET banned_until = ? WHERE id = ?", (ban_time.isoformat(), target_uid))
                    conn.commit()
                    conn.close()
                    backup_users_to_json()

                if target_socks:
                    await manager.broadcast_to_room(room, {"type": "sentinel", "text": "Sentinel joins the chat."})
                    await manager.broadcast_to_room(room, {"type": "sentinel", "text": f"{target_name} has been banned for {hours} hours."})
                    await manager.broadcast_to_room(room, {"type": "sentinel", "text": "Sentinel leaves the chat."})
                    for ts in target_socks:
                        await ts.send_json({"type": "force_kick"})

    except (WebSocketDisconnect, asyncio.TimeoutError):
        r, name, announce = manager.disconnect(websocket)
        if r and name and announce:
            await manager.broadcast_to_room(r, {"type": "system", "text": f"{name} leaves the chat."})
            await manager.broadcast_room_users(r)
        await manager.broadcast_global_room_status()
        await broadcast_global_buddies_presence()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "server:app",
        host="0.0.0.0",
        port=443,
        ssl_keyfile="/etc/letsencrypt/live/u.rgnaudio.ovh/privkey.pem",
        ssl_certfile="/etc/letsencrypt/live/u.rgnaudio.ovh/fullchain.pem"
    )
