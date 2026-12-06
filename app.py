#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os, re, json, uuid, time, mimetypes, threading, subprocess, socket, select, sys, http.client, hashlib, random
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from urllib.parse import parse_qs, urlparse, quote, unquote


# ---------- CONFIG ----------
# Override via environment variables on your home server, e.g.:
#   PUBLIC_HOST=192.168.1.50 PUBLIC_PORT=8000 python app.py
HOST = os.environ.get('CHAT_HOST', '0.0.0.0')
PORT = int(os.environ.get('CHAT_PORT', '8000'))
PUBLIC_HOST = os.environ.get('PUBLIC_HOST', '')
PUBLIC_PORT = int(os.environ.get('PUBLIC_PORT', os.environ.get('CHAT_PORT', '8000')))
PUBLIC_PROTOCOL = os.environ.get('PUBLIC_PROTOCOL', 'http')

def _build_public_base_url():
    host = PUBLIC_HOST or 'localhost'
    default_port = 443 if PUBLIC_PROTOCOL == 'https' else 80
    if PUBLIC_PORT == default_port:
        return f'{PUBLIC_PROTOCOL}://{host}'
    return f'{PUBLIC_PROTOCOL}://{host}:{PUBLIC_PORT}'

PUBLIC_BASE_URL = _build_public_base_url()

# GET paths/prefixes that must return JSON errors, not HTML error pages
_API_GET_PATHS = frozenset({
    '/messages', '/stream', '/my_groups', '/whoami', '/online_users',
    '/call_participants', '/current_announcement', '/chat_list',
    '/chat_list_stream', '/start_chat',
})
_API_GET_PREFIXES = (
    '/profile/', '/user_avatar/', '/pinox/', '/vidinox/', '/animox/',
    '/spotinox/', '/tweetox/', '/quotox/', '/ideaox/', '/collab/',
    '/files/', '/icons/',
)

STATIC_DIR = 'staticm'
LANDING_DIR = 'landing'
FUN_DIR = 'Fun'
ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
BOARD_ROOT = os.path.join(ROOT_DIR, FUN_DIR, 'Board')
BOARD_PORT = int(os.environ.get('BOARD_PORT', '3001'))
BOARD_HOST = os.environ.get('BOARD_HOST', '127.0.0.1')
BOARD_ENABLED = os.environ.get('BOARD_ENABLED', '1').lower() not in ('0', 'false', 'no')
_board_process = None
DATA_DIR   = 'data'
FILES_DIR = os.path.join(DATA_DIR, 'files')
MAX_UPLOAD_SIZE = int(os.environ.get('MAX_UPLOAD_SIZE', str(200 * 1024 * 1024)))
USERS_FILE = os.path.join(STATIC_DIR, 'users.json')   # moved into static/
GROUPS_FILE = os.path.join(STATIC_DIR, 'groups.json')
PASSWORDS_FILE = os.path.join(DATA_DIR, 'user_passwords.json')
CONVERSATION_MAP_FILE = os.path.join(DATA_DIR, 'conversation_map.json')
SESSION_COOKIE = 'session_id'
SESSION_TIMEOUT = 60 * 60 * 24  # 1 day

# ---------- BOARD COLLAB SERVER ----------
def _board_server_ready():
    try:
        with socket.create_connection((BOARD_HOST, BOARD_PORT), timeout=0.5):
            return True
    except OSError:
        return False


def start_board_server():
    """Start the Board WebSocket server (Node) for /collab sync."""
    global _board_process
    if not BOARD_ENABLED:
        print('[Board] Collaboration server disabled (BOARD_ENABLED=0)')
        return None
    if _board_server_ready():
        print(f'[Board] Collaboration server already running on {BOARD_HOST}:{BOARD_PORT}')
        return None

    server_entry = os.path.join(BOARD_ROOT, 'server', 'dist', 'index.js')
    if not os.path.isfile(server_entry):
        print('[Board] Missing server build — run: cd Fun/Board && npm install && npm run build -w server')
        return None

    persistence_dir = os.path.join(BOARD_ROOT, 'server', 'data')
    os.makedirs(persistence_dir, exist_ok=True)

    env = os.environ.copy()
    env.update({
        'PORT': str(BOARD_PORT),
        'HOST': BOARD_HOST,
        'CORS_ORIGIN': '*',
        'PERSISTENCE_DIR': persistence_dir,
        'STATIC_DIR': os.path.join(BOARD_ROOT, 'client', 'dist'),
    })

    popen_kwargs = {
        'cwd': os.path.join(BOARD_ROOT, 'server'),
        'env': env,
        'stdout': subprocess.PIPE,
        'stderr': subprocess.STDOUT,
    }
    if sys.platform == 'win32':
        popen_kwargs['creationflags'] = subprocess.CREATE_NO_WINDOW

    try:
        _board_process = subprocess.Popen(['node', server_entry], **popen_kwargs)
    except FileNotFoundError:
        print('[Board] Node.js not found — install Node 20+ or set BOARD_ENABLED=0')
        return None

    def _log_output():
        if _board_process.stdout:
            for line in _board_process.stdout:
                print(f'[Board] {line.decode("utf-8", errors="replace").rstrip()}')

    threading.Thread(target=_log_output, daemon=True).start()

    for _ in range(50):
        if _board_process.poll() is not None:
            print('[Board] Collaboration server exited during startup')
            return None
        if _board_server_ready():
            print(f'[Board] Collaboration server ready on ws://{BOARD_HOST}:{BOARD_PORT}/collab')
            return _board_process
        time.sleep(0.1)

    print('[Board] Warning: collaboration server did not become ready in time')
    return _board_process


def stop_board_server():
    global _board_process
    if _board_process and _board_process.poll() is None:
        _board_process.terminate()
        try:
            _board_process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            _board_process.kill()
        print('[Board] Collaboration server stopped')
    _board_process = None


# ---------- STATE ----------
sessions = {}          # session_id -> {username, expires}
sse_subscribers = {}   # room -> list of (handler, connection_id)
sub_lock = threading.Lock()
online_users_cache = set()  # Cache of currently online users
online_users_lock = threading.Lock()
active_calls = {}      # room -> set of usernames in call
call_lock = threading.Lock()
announcement_cooldowns = {}  # username -> last_announcement_time
announcement_lock = threading.Lock()
current_announcement = None  # Current active announcement
dismissed_announcements = {}  # username -> set of dismissed announcement IDs

# ---------- UPLOAD UTILS ----------
def sanitize_filename(name):
    """Strip path traversal and unsafe characters from an upload filename."""
    name = os.path.basename(unquote(name or 'file'))
    base, ext = os.path.splitext(name)
    safe_base = re.sub(r'[^\w.\-]', '_', base)[:80] or 'file'
    safe_ext = re.sub(r'[^\w.]', '', ext.lower())[:12]
    return f'{safe_base}{safe_ext}'

def make_upload_rel_path(username, original_filename):
    """Build a stable relative path: username/uuid_filename.ext"""
    safe_name = sanitize_filename(original_filename)
    unique = uuid.uuid4().hex[:12]
    return f'{username}/{unique}_{safe_name}'

def build_file_url(rel_path):
    """Return a relative URL that works on any host/port."""
    return f'/files/{quote(rel_path, safe="/")}'

def resolve_file_path(rel_path):
    """Resolve a /files/... path safely, blocking directory traversal."""
    rel_path = unquote(rel_path or '').replace('\\', '/').lstrip('/')
    if '..' in rel_path.split('/'):
        return None
    full = os.path.normpath(os.path.join(FILES_DIR, rel_path))
    files_root = os.path.normpath(FILES_DIR)
    if not full.startswith(files_root + os.sep) and full != files_root:
        return None
    return full

# ---------- UTILS ----------
def load_json(path, default):
    try:
        if not os.path.exists(path):
            with open(path, 'w', encoding='utf8') as f:
                json.dump(default, f, indent=2)
            return default
        with open(path, 'r', encoding='utf8') as f:
            return json.load(f)
    except json.JSONDecodeError as e:
        print(f"JSON decode error in {path}: {e}")
        # Backup corrupted file
        try:
            backup_path = f"{path}.backup"
            if os.path.exists(path):
                import shutil
                shutil.copy(path, backup_path)
                print(f"Backed up corrupted file to {backup_path}")
        except Exception as backup_err:
            print(f"Failed to backup corrupted file: {backup_err}")
        return default
    except Exception as e:
        print(f"Error loading {path}: {e}")
        return default

def save_json(path, data):
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        # Write to temp file first, then rename (atomic operation)
        temp_path = f"{path}.tmp"
        with open(temp_path, 'w', encoding='utf8') as f:
            json.dump(data, f, indent=2)
        # Atomic rename
        if os.path.exists(path):
            os.replace(temp_path, path)
        else:
            os.rename(temp_path, path)
    except Exception as e:
        print(f"Error saving {path}: {e}")
        # Clean up temp file if it exists
        try:
            temp_path = f"{path}.tmp"
            if os.path.exists(temp_path):
                os.remove(temp_path)
        except:
            pass

def load_groups():
    return load_json(GROUPS_FILE, {})

def save_groups(groups):
    """Save groups to file"""
    return save_json(GROUPS_FILE, groups)

def load_passwords():
    """Load user passwords"""
    return load_json(PASSWORDS_FILE, {})

def save_passwords(passwords):
    """Save user passwords"""
    save_json(PASSWORDS_FILE, passwords)

USERNAME_RE = re.compile(r'^[a-zA-Z0-9_.-]{3,32}$')
PHONE_RE = re.compile(r'^[\d+\s()-]{0,20}$')

def _wants_json_response(handler):
    accept = handler.headers.get('Accept', '')
    return (
        handler.headers.get('X-Requested-With') == 'XMLHttpRequest'
        or 'application/json' in accept
    )

def _auth_json_response(handler, status, payload):
    handler.send_response(status)
    handler.send_header('Content-Type', 'application/json; charset=utf-8')
    handler.end_headers()
    handler.wfile.write(json.dumps(payload, ensure_ascii=False).encode('utf-8'))

def _auth_redirect(handler, location, cookie=None):
    handler.send_response(302)
    if cookie:
        handler.send_header('Set-Cookie', cookie)
    handler.send_header('Location', location)
    handler.end_headers()

def _assign_user_colors(username):
    def random_dark_color():
        return f'#{random.randint(0, 100):02x}{random.randint(0, 100):02x}{random.randint(0, 100):02x}'

    def random_light_color():
        return f'#{random.randint(200, 255):02x}{random.randint(200, 255):02x}{random.randint(200, 255):02x}'

    colors = load_json(os.path.join(STATIC_DIR, 'user_colors.json'), {'dark': {}, 'light': {}})
    colors.setdefault('dark', {})[username] = random_dark_color()
    colors.setdefault('light', {})[username] = random_light_color()
    save_json(os.path.join(STATIC_DIR, 'user_colors.json'), colors)

def _create_user_profile(username, phone=''):
    profile_dir = os.path.join(DATA_DIR, 'profiles', username)
    os.makedirs(profile_dir, exist_ok=True)
    profile = {
        'bio': '',
        'picture': '',
        'showOnline': True,
        'displayName': username,
    }
    if phone:
        profile['phone'] = phone
    save_json(os.path.join(profile_dir, 'user.json'), profile)

def load_conversation_map():
    """Load the conversation mapping with new structure"""
    default = {
        "conversations": {
            "global": {
                "id": "global",
                "type": "global",
                "name": "Global Chat",
                "participants": [],
                "created": time.time(),
                "lastMessage": None,
                "lastMessageTime": None
            }
        },
        "userConversations": {}
    }
    return load_json(CONVERSATION_MAP_FILE, default)

def save_conversation_map(conv_map):
    """Save the conversation mapping"""
    save_json(CONVERSATION_MAP_FILE, conv_map)

def get_or_create_private_conversation(user1, user2):
    """Get or create a private conversation between two users"""
    conv_map = load_conversation_map()
    
    # Create a consistent key (sorted usernames)
    key = '_'.join(sorted([user1, user2]))
    conv_id = f"private_{key}"
    
    # If conversation doesn't exist, create it
    if conv_id not in conv_map.get("conversations", {}):
        conv_map.setdefault("conversations", {})[conv_id] = {
            "id": conv_id,
            "type": "private",
            "participants": sorted([user1, user2]),
            "created": time.time(),
            "lastMessage": None,
            "lastMessageTime": None
        }
        
        # Add to both users' conversation lists
        conv_map.setdefault("userConversations", {}).setdefault(user1, []).append(conv_id)
        conv_map.setdefault("userConversations", {}).setdefault(user2, []).append(conv_id)
        
        save_conversation_map(conv_map)
    
    return conv_id

def get_conversation_id(user1, user2):
    """Get or create a unique conversation ID for two users (backward compatibility)"""
    return get_or_create_private_conversation(user1, user2)

def get_message_path(room, to_user=None):
    try:
        if room == 'global':
            return os.path.join(DATA_DIR, 'messages', 'global.json')

        groups = load_groups()
        if room in groups:
            # group chat – one shared file per group
            return os.path.join(DATA_DIR, 'groups', f'{room}.json')

        # private chat - room should be in format "private_user1_user2"
        if room.startswith('private_'):
            return os.path.join(DATA_DIR, 'private', f'{room}.json')
        
        # Fallback for old format
        return os.path.join(DATA_DIR, 'private', f'{room}.json')
    except Exception as e:
        print(f"Error getting message path for room {room}: {e}")
        # Return a safe default
        return os.path.join(DATA_DIR, 'messages', 'global.json')


def _is_benign_disconnect(exc):
    """True for normal client disconnects — not worth logging."""
    if isinstance(exc, (ConnectionResetError, BrokenPipeError, ConnectionAbortedError)):
        return True
    if isinstance(exc, OSError):
        winerror = getattr(exc, 'winerror', None)
        if winerror in (10053, 10054, 10058):  # aborted, reset, already shut down
            return True
        if getattr(exc, 'errno', None) in (104, 32):  # ECONNRESET, EPIPE
            return True
    return False


def add_message(room, msg):
    try:
        path = get_message_path(room, msg.get('to'))
        data = load_json(path, [])
        data.append(msg)
        save_json(path, data)
    except Exception as e:
        print(f"Error adding message to room {room}: {e}")
        import traceback
        traceback.print_exc()

def broadcast(room, msg):
    with sub_lock:
        subs = sse_subscribers.get(room, []).copy()
    for handler, conn_id in subs:
        try:
            handler.wfile.write(f"data: {json.dumps(msg)}\n\n".encode('utf-8'))
            handler.wfile.flush()
        except Exception as e:
            if _is_benign_disconnect(e):
                with sub_lock:
                    current_subs = sse_subscribers.get(room, [])
                    sse_subscribers[room] = [s for s in current_subs if s[1] != conn_id]
                continue
            print(f"Error broadcasting to room {room}: {e}")
            try:
                handler.finish()
            except:
                pass

def broadcast_chat_list_update(conv_id, sender_username):
    """Broadcast chat list update to all participants in a conversation"""
    try:
        conv_map = load_conversation_map()
        conversations = conv_map.get("conversations", {})
        
        if conv_id not in conversations:
            return
        
        # Get all participants
        participants = []
        if conv_id == "global":
            # For global chat, notify all users
            all_users = load_json(os.path.join(STATIC_DIR, 'users.json'), [])
            participants = all_users
        else:
            participants = conversations[conv_id].get("participants", [])
        
        # Send update to each participant's chat list stream
        for participant in participants:
            room = f'chat_list_{participant}'
            
            # Build chat list for this user
            user_convs = conv_map.get("userConversations", {}).get(participant, [])
            unread_map = conv_map.get("unreadMessages", {})
            chat_list = []
            
            # Always include global chat first
            if "global" in conversations:
                global_conv = conversations["global"].copy()
                global_msgs = load_json(os.path.join(DATA_DIR, 'messages', 'global.json'), [])
                if global_msgs:
                    last_msg = global_msgs[-1]
                    global_conv["lastMessage"] = last_msg.get("content", "")[:50]
                    global_conv["lastMessageTime"] = last_msg.get("ts")
                    global_conv["lastMessageFrom"] = last_msg.get("from")
                
                global_unread_key = f"global_{participant}"
                global_conv["unreadCount"] = unread_map.get(global_unread_key, 0)
                chat_list.append(global_conv)
            
            # Add user's other conversations
            for cid in user_convs:
                if cid == "global":
                    continue
                
                if cid not in conversations:
                    continue
                
                conv = conversations[cid].copy()
                
                if conv.get("type") == "private":
                    msg_path = os.path.join(DATA_DIR, 'private', f'{cid}.json')
                    msgs = load_json(msg_path, [])
                    if msgs:
                        last_msg = msgs[-1]
                        conv["lastMessage"] = last_msg.get("content", "")[:50]
                        conv["lastMessageTime"] = last_msg.get("ts")
                        conv["lastMessageFrom"] = last_msg.get("from")
                    
                    unread_key = f"{cid}_{participant}"
                    conv["unreadCount"] = unread_map.get(unread_key, 0)
                    
                elif conv.get("type") == "group":
                    msg_path = os.path.join(DATA_DIR, 'groups', f'{conv.get("name")}.json')
                    msgs = load_json(msg_path, [])
                    if msgs:
                        last_msg = msgs[-1]
                        conv["lastMessage"] = last_msg.get("content", "")[:50]
                        conv["lastMessageTime"] = last_msg.get("ts")
                        conv["lastMessageFrom"] = last_msg.get("from")
                    
                    unread_key = f"{cid}_{participant}"
                    conv["unreadCount"] = unread_map.get(unread_key, 0)
                
                chat_list.append(conv)
            
            # Sort by last message time
            non_global = [c for c in chat_list if c.get("id") != "global"]
            global_chat = [c for c in chat_list if c.get("id") == "global"]
            non_global.sort(key=lambda x: x.get("lastMessageTime") or 0, reverse=True)
            chat_list = global_chat + non_global
            
            # Broadcast to this user's chat list stream
            broadcast(room, {'chats': chat_list})
            
    except Exception as e:
        print(f"Error broadcasting chat list update: {e}")
        import traceback
        traceback.print_exc()


def new_session(username):
    sid = str(uuid.uuid4())
    sessions[sid] = {'username': username,
                     'expires': time.time() + SESSION_TIMEOUT}
    return sid

def get_username_from_cookie(handler):
    cookie = handler.headers.get('Cookie')
    if not cookie:
        return None
    for part in cookie.split(';'):
        name, _, value = part.strip().partition('=')
        if name == SESSION_COOKIE:
            sess = sessions.get(value)
            if sess and sess['expires'] > time.time():
                return sess['username']
    return None

def update_online_users():
    """Update the cache of online users based on active sessions and privacy settings"""
    global online_users_cache
    with online_users_lock:
        online_users_cache = set()
        for sess in sessions.values():
            if sess['expires'] > time.time():
                username = sess['username']
                # Check if user wants to be shown as online
                profile_path = os.path.join(DATA_DIR, 'profiles', username, 'user.json')
                if os.path.exists(profile_path):
                    try:
                        with open(profile_path, 'r', encoding='utf-8') as f:
                            profile = json.load(f)
                            # Default to True if not set
                            if profile.get('showOnline', True):
                                online_users_cache.add(username)
                    except Exception:
                        # If error reading profile, show as online by default
                        online_users_cache.add(username)
                else:
                    # No profile yet, show as online by default
                    online_users_cache.add(username)


# ---------- HANDLER ----------
class ChatHandler(SimpleHTTPRequestHandler):
    # Override to suppress error messages in console
    def log_error(self, format, *args):
        # Log errors but don't crash
        print(f"[ERROR] {format % args}")

    def _wants_html_error_page(self):
        """Browser navigation → themed error.html; API/XHR → JSON."""
        parsed = urlparse(self.path)
        path = parsed.path

        if path.rstrip('/') == '/error.html':
            return False

        if self.command not in ('GET', 'HEAD'):
            return False

        if path in _API_GET_PATHS:
            return False
        if any(path.startswith(prefix) for prefix in _API_GET_PREFIXES):
            return False

        dest = self.headers.get('Sec-Fetch-Dest', '')
        if dest and dest not in ('document', 'iframe', ''):
            return False

        accept = self.headers.get('Accept', '')
        if 'application/json' in accept and 'text/html' not in accept and '*/*' not in accept:
            return False

        return True

    def _send_json_error(self, code, message=None):
        if message is None:
            message = self.responses.get(code, ('Error', ''))[0]
        body = json.dumps({'error': message, 'code': code}, ensure_ascii=False).encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(body)

    def _send_html_error_page(self, code, message=None):
        error_file = os.path.join(STATIC_DIR, 'error.html')
        if not os.path.isfile(error_file):
            SimpleHTTPRequestHandler.send_error(self, code, message)
            return

        with open(error_file, 'r', encoding='utf-8') as f:
            html = f.read()

        inject = (
            f'<script>window.__PX_ERROR__={{code:{int(code)},'
            f'details:{json.dumps(str(message) if message else "")}}};</script>'
        )
        html = html.replace('</body>', inject + '\n</body>', 1)

        encoded = html.encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.send_header('Content-Length', str(len(encoded)))
        self.send_header('Cache-Control', 'no-cache')
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(encoded)

    def send_error(self, code, message=None, explain=None):
        if self._wants_html_error_page():
            self._send_html_error_page(code, message)
        else:
            self._send_json_error(code, message)
    
    # Override to handle exceptions gracefully
    def handle(self):
        try:
            super().handle()
        except Exception as e:
            if _is_benign_disconnect(e):
                return
            raise

    def handle_one_request(self):
        try:
            super().handle_one_request()
        except Exception as e:
            if _is_benign_disconnect(e):
                self.close_connection = True
                return
            print(f"[ERROR] Error handling request: {e}")
            import traceback
            traceback.print_exc()

    def finish(self):
        if getattr(self, '_ws_proxied', False):
            return
        super().finish()

    def _proxy_board_http(self, method):
        parsed = urlparse(self.path)
        target = parsed.path
        if parsed.query:
            target += '?' + parsed.query

        content_length = int(self.headers.get('Content-Length', 0))
        body = self.rfile.read(content_length) if content_length else None

        skip = {'host', 'connection', 'keep-alive', 'proxy-connection', 'te', 'trailer', 'transfer-encoding'}
        headers = {k: v for k, v in self.headers.items() if k.lower() not in skip}

        try:
            conn = http.client.HTTPConnection(BOARD_HOST, BOARD_PORT, timeout=30)
            conn.request(method, target, body=body, headers=headers)
            resp = conn.getresponse()
            self.send_response(resp.status)
            for key, value in resp.getheaders():
                if key.lower() not in ('transfer-encoding', 'connection'):
                    self.send_header(key, value)
            self.end_headers()
            while True:
                chunk = resp.read(65536)
                if not chunk:
                    break
                self.wfile.write(chunk)
            conn.close()
        except OSError as e:
            print(f'[Board] HTTP proxy error: {e}')
            self.send_error(502, 'Board collaboration server unavailable')

    def _proxy_board_websocket(self):
        parsed = urlparse(self.path)
        target = parsed.path
        if parsed.query:
            target += '?' + parsed.query

        try:
            upstream = socket.create_connection((BOARD_HOST, BOARD_PORT), timeout=10)
        except OSError as e:
            print(f'[Board] WebSocket proxy connect failed: {e}')
            self.send_error(502, 'Board collaboration server unavailable')
            return

        skip = {'host'}
        header_lines = [f'{self.command} {target} HTTP/1.1']
        for key, value in self.headers.items():
            if key.lower() in skip:
                continue
            header_lines.append(f'{key}: {value}')
        header_lines.append(f'Host: {BOARD_HOST}:{BOARD_PORT}')
        request_bytes = ('\r\n'.join(header_lines) + '\r\n\r\n').encode('latin-1', errors='replace')

        client = self.connection
        self._ws_proxied = True
        self.close_connection = True

        try:
            upstream.sendall(request_bytes)
            response = upstream.recv(4096)
            if not response:
                return
            client.sendall(response)
            if b' 101 ' not in response.split(b'\r\n', 1)[0]:
                return

            sockets = [client, upstream]
            while True:
                readable, _, exceptional = select.select(sockets, [], sockets, 120)
                if exceptional or not readable:
                    break
                for sock in readable:
                    peer = upstream if sock is client else client
                    data = sock.recv(65536)
                    if not data:
                        return
                    peer.sendall(data)
        except OSError:
            pass
        finally:
            for sock in (client, upstream):
                try:
                    sock.close()
                except OSError:
                    pass

    def _handle_board_collab(self):
        if not _board_server_ready():
            self.send_error(503, 'Board collaboration server is starting — retry in a moment')
            return
        if self.headers.get('Upgrade', '').lower() == 'websocket':
            self._proxy_board_websocket()
        else:
            self._proxy_board_http('GET')
    
    # ── GET -------------------------------------------------------------
    def do_GET(self):
        parsed = urlparse(self.path)

        if parsed.path in ('/404', '/error'):
            qs = parse_qs(parsed.query)
            code = int(qs.get('code', ['404'])[0] or 404)
            details = qs.get('details', [None])[0]
            self._send_html_error_page(code, details)
            return

        if parsed.path.startswith('/collab'):
            self._handle_board_collab()
            return

        # Check authentication for protected pages
        if parsed.path in ['/app.html', '/user-profile.html'] or parsed.path.startswith('/profile/'):
            username = get_username_from_cookie(self)
            if not username:
                # Not authenticated, redirect to login
                self.send_response(302)
                self.send_header('Location', '/index.html')
                self.end_headers()
                return

        if parsed.path == '/stream':
            self.handle_stream(parsed.query)
            return

        if parsed.path.startswith('/profile/'):
            # /profile/<user>
            user = parsed.path.split('/')[-1]
            self.handle_profile_get(user)
            return
            # New: /messages?room=global   or   /messages?to=user
        if parsed.path == '/messages':
            qs = parse_qs(parsed.query)
            to_user = qs.get('to', [None])[0]
            room = to_user if to_user else 'global'
            self.handle_messages(room)
            return
        
        # New: /my_groups - returns groups for current user
        if parsed.path == '/my_groups':
            self.handle_my_groups()
            return
        
        # New: /whoami - returns current logged-in username
        if parsed.path == '/whoami':
            self.handle_whoami()
            return
        
        # New: /user_avatar/<username> - returns user's profile picture URL
        if parsed.path.startswith('/user_avatar/'):
            username = parsed.path.split('/')[-1]
            self.handle_user_avatar(username)
            return
        
        # New: /online_users - returns list of currently online users
        if parsed.path == '/online_users':
            self.handle_online_users()
            return
        
        # New: /call_participants - returns list of users in the current call
        if parsed.path == '/call_participants':
            self.handle_call_participants()
            return
        
        # New: /current_announcement - returns current active announcement
        if parsed.path == '/current_announcement':
            self.handle_current_announcement()
            return
        
        # New: /chat_list - returns all conversations for current user
        if parsed.path == '/chat_list':
            self.handle_chat_list()
            return
        
        # New: /chat_list_stream - SSE for real-time chat list updates
        if parsed.path == '/chat_list_stream':
            self.handle_chat_list_stream()
            return
        
        # New: /start_chat - creates a new private chat with a user
        if parsed.path == '/start_chat':
            qs = parse_qs(parsed.query)
            target_user = qs.get('user', [None])[0]
            if target_user:
                self.handle_start_chat(target_user)
            else:
                self.send_error(400, 'User parameter required')
            return
        
        # New: /all_users - returns list of all users
        if parsed.path == '/all_users':
            self.handle_all_users()
            return
        
        # New: /create_group - creates a new group
        if parsed.path == '/create_group':
            self.handle_create_group()
            return
        
        # New: /personal_page - get/post personal page content
        if parsed.path.startswith('/personal_page'):
            qs = parsed.query
            self.handle_personal_page(qs)
            return
        
        # New: /stories - get all active stories
        if parsed.path == '/stories':
            self.handle_get_stories()
            return
        
        # Pinox: /pinox/posts - returns all posts
        if parsed.path == '/pinox/posts':
            self.handle_pinox_posts()
            return
        
        # Pinox: /pinox/user/<username> - returns user's posts
        if parsed.path.startswith('/pinox/user/'):
            username = parsed.path.split('/')[-1]
            self.handle_pinox_user_posts(username)
            return
        
        # Pinox: /pinox/post/<post_id> - returns single post
        if parsed.path.startswith('/pinox/post/'):
            post_id = parsed.path.split('/')[-1]
            self.handle_pinox_post_detail(post_id)
            return
        
        # Config: /api/config - returns server configuration
        if parsed.path == '/api/config':
            self.handle_config()
            return
        
        # Vidinox: /vidinox/videos - returns all videos
        if parsed.path == '/vidinox/videos':
            self.handle_vidinox_videos()
            return
        
        # Vidinox: /vidinox/user/<username> - returns user's videos
        if parsed.path.startswith('/vidinox/user/'):
            username = parsed.path.split('/')[-1]
            self.handle_vidinox_user_videos(username)
            return
        
        # Vidinox: /vidinox/video/<video_id> - returns single video
        if parsed.path.startswith('/vidinox/video/'):
            video_id = parsed.path.split('/')[-1]
            self.handle_vidinox_video_detail(video_id)
            return
        
        # animox: /animox/videos - returns all videos
        if parsed.path == '/animox/videos':
            self.handle_animox_videos()
            return
        
        # animox: /animox/user/<username> - returns user's videos
        if parsed.path.startswith('/animox/user/'):
            username = parsed.path.split('/')[-1]
            self.handle_animox_user_videos(username)
            return
        
        # animox: /animox/video/<video_id> - returns single video
        if parsed.path.startswith('/animox/video/'):
            video_id = parsed.path.split('/')[-1]
            self.handle_animox_video_detail(video_id)
            return
        
        # Spotinox: /spotinox/tracks - returns all tracks
        if parsed.path == '/spotinox/tracks':
            self.handle_spotinox_tracks()
            return
        
        # Spotinox: /spotinox/user/<username> - returns user's tracks
        if parsed.path.startswith('/spotinox/user/'):
            username = parsed.path.split('/')[-1]
            self.handle_spotinox_user_tracks(username)
            return
        
        # Spotinox: /spotinox/track/<track_id> - returns single track
        if parsed.path.startswith('/spotinox/track/'):
            track_id = parsed.path.split('/')[-1]
            self.handle_spotinox_track_detail(track_id)
            return
        
        # Spotinox: /spotinox/playlists - returns all playlists
        if parsed.path == '/spotinox/playlists':
            self.handle_spotinox_playlists()
            return
        
        # Spotinox: /spotinox/playlist/<playlist_id> - returns playlist detail
        if parsed.path.startswith('/spotinox/playlist/'):
            playlist_id = parsed.path.split('/')[-1]
            self.handle_spotinox_playlist_detail(playlist_id)
            return
        
        # Tweetox: /tweetox/tweets - returns all tweets
        if parsed.path == '/tweetox/tweets':
            self.handle_tweetox_tweets()
            return
        
        # Tweetox: /tweetox/user/<username> - returns user's tweets
        if parsed.path.startswith('/tweetox/user/'):
            username = parsed.path.split('/')[-1]
            self.handle_tweetox_user_tweets(username)
            return
        
        # Tweetox: /tweetox/tweet/<tweet_id> - returns single tweet
        if parsed.path.startswith('/tweetox/tweet/'):
            tweet_id = parsed.path.split('/')[-1]
            self.handle_tweetox_tweet_detail(tweet_id)
            return
        
        # Quotox: /quotox/quotes - returns all quotes
        if parsed.path == '/quotox/quotes':
            self.handle_quotox_quotes()
            return
        
        # Quotox: /quotox/user/<username> - returns user's quotes
        if parsed.path.startswith('/quotox/user/'):
            username = parsed.path.split('/')[-1]
            self.handle_quotox_user_quotes(username)
            return
        
        # Quotox: /quotox/quote/<quote_id> - returns single quote
        if parsed.path.startswith('/quotox/quote/'):
            quote_id = parsed.path.split('/')[-1]
            self.handle_quotox_quote_detail(quote_id)
            return
        
        # Ideaox: /ideaox/ideas - returns all ideas
        if parsed.path == '/ideaox/ideas':
            self.handle_ideaox_ideas()
            return
        
        # Ideaox: /ideaox/user/<username> - returns user's ideas
        if parsed.path.startswith('/ideaox/user/'):
            username = parsed.path.split('/')[-1]
            self.handle_ideaox_user_ideas(username)
            return
        
        # Ideaox: /ideaox/idea/<idea_id> - returns single idea
        if parsed.path.startswith('/ideaox/idea/'):
            idea_id = parsed.path.split('/')[-1]
            self.handle_ideaox_idea_detail(idea_id)
            return
        
        # Normal static file requests
        self.path = parsed.path
        super().do_GET()

#__MESSAGE HANDLER FOR PRV BACKLOGING
    def handle_messages(self, room):
        username = get_username_from_cookie(self)
        if not username:
            self.send_response(401)
            self.end_headers()
            return
            
        # For private chats, get the conversation ID
        groups = load_groups()
        if room not in groups and room != 'global':
            # It's a private chat - room is the target user
            conv_id = get_or_create_private_conversation(username, room)
            path = os.path.join(DATA_DIR, 'private', f'{conv_id}.json')
        else:
            path = get_message_path(room)
        
        msgs = load_json(path, [])
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(json.dumps(msgs).encode('utf-8'))

#__MY GROUPS HANDLER - returns groups for current user
    def handle_my_groups(self):
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_response(200)  # Changed from 401 to 200
                self.send_header('Content-Type', 'application/json')
                self.send_header('Cache-Control', 'no-cache')
                self.end_headers()
                self.wfile.write(json.dumps({}).encode('utf-8'))
                return
            
            # Load all groups
            groups = load_groups()
            
            # Filter groups where user is a member
            user_groups = {}
            for group_name, members in groups.items():
                if username in members:
                    user_groups[group_name] = members
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps(user_groups).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_my_groups: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({"error": str(e)}).encode('utf-8'))

#__USER AVATAR HANDLER - returns user's profile picture URL
    def handle_user_avatar(self, username):
        try:
            profile_path = os.path.join(DATA_DIR, 'profiles', username, 'user.json')
            
            if os.path.exists(profile_path):
                with open(profile_path, 'r', encoding='utf-8') as f:
                    profile = json.load(f)
                    picture = profile.get('picture', '')
            else:
                picture = ''
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'picture': picture}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_user_avatar: {e}")
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'picture': ''}).encode('utf-8'))

#__WHOAMI HANDLER - returns current logged-in username
    def handle_whoami(self):
        try:
            username = get_username_from_cookie(self)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'username': username or ''}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_whoami: {e}")
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'username': ''}).encode('utf-8'))

#__ONLINE USERS HANDLER - returns list of currently online users
    def handle_online_users(self):
        try:
            update_online_users()  # Update the cache
            
            with online_users_lock:
                users_list = list(online_users_cache)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'users': users_list}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_online_users: {e}")
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'users': []}).encode('utf-8'))

#__CALL PARTICIPANTS HANDLER - returns list of users in the current call
    def handle_call_participants(self):
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_response(401)
                self.end_headers()
                return
            
            # Get room from query parameter
            parsed = urlparse(self.path)
            qs = parse_qs(parsed.query)
            room = qs.get('room', ['global'])[0]
            
            with call_lock:
                participants = list(active_calls.get(room, set()))
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'participants': participants}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_call_participants: {e}")
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'participants': []}).encode('utf-8'))

#__CURRENT ANNOUNCEMENT HANDLER - returns current active announcement
    def handle_current_announcement(self):
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_response(401)
                self.end_headers()
                return
            
            global current_announcement, dismissed_announcements
            
            # Check if user has dismissed this announcement
            if current_announcement:
                announcement_id = current_announcement.get('id')
                user_dismissed = dismissed_announcements.get(username, set())
                
                if announcement_id not in user_dismissed:
                    # User hasn't dismissed it, return the announcement
                    self.send_response(200)
                    self.send_header('Content-Type', 'application/json')
                    self.send_header('Cache-Control', 'no-cache')
                    self.end_headers()
                    self.wfile.write(json.dumps(current_announcement).encode('utf-8'))
                    return
            
            # No announcement or user dismissed it
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'announcement': None}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_current_announcement: {e}")
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'announcement': None}).encode('utf-8'))

    # ── CHAT LIST HANDLER - returns all conversations for current user
    def handle_chat_list(self):
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_response(401)
                self.end_headers()
                return

            conv_map = load_conversation_map()
            conversations = conv_map.get("conversations", {})
            user_convs = conv_map.get("userConversations", {}).get(username, [])
            unread_map = conv_map.get("unreadMessages", {})

            # Build chat list with metadata
            chat_list = []

            # Always include global chat first
            if "global" in conversations:
                global_conv = conversations["global"].copy()
                # Get last message from global chat
                global_msgs = load_json(os.path.join(DATA_DIR, 'messages', 'global.json'), [])
                if global_msgs:
                    last_msg = global_msgs[-1]
                    global_conv["lastMessage"] = last_msg.get("content", "")[:50]
                    global_conv["lastMessageTime"] = last_msg.get("ts")
                    global_conv["lastMessageFrom"] = last_msg.get("from")
                
                # Get unread count for global
                global_unread_key = f"global_{username}"
                global_conv["unreadCount"] = unread_map.get(global_unread_key, 0)
                
                chat_list.append(global_conv)

            # Add user's other conversations
            for conv_id in user_convs:
                if conv_id == "global":
                    continue

                if conv_id not in conversations:
                    continue

                conv = conversations[conv_id].copy()

                # Get last message
                if conv.get("type") == "private":
                    msg_path = os.path.join(DATA_DIR, 'private', f'{conv_id}.json')
                    msgs = load_json(msg_path, [])
                    if msgs:
                        last_msg = msgs[-1]
                        conv["lastMessage"] = last_msg.get("content", "")[:50]
                        conv["lastMessageTime"] = last_msg.get("ts")
                        conv["lastMessageFrom"] = last_msg.get("from")
                    
                    # Get unread count
                    unread_key = f"{conv_id}_{username}"
                    conv["unreadCount"] = unread_map.get(unread_key, 0)
                    
                elif conv.get("type") == "group":
                    msg_path = os.path.join(DATA_DIR, 'groups', f'{conv.get("name")}.json')
                    msgs = load_json(msg_path, [])
                    if msgs:
                        last_msg = msgs[-1]
                        conv["lastMessage"] = last_msg.get("content", "")[:50]
                        conv["lastMessageTime"] = last_msg.get("ts")
                        conv["lastMessageFrom"] = last_msg.get("from")
                    
                    # Get unread count
                    unread_key = f"{conv_id}_{username}"
                    conv["unreadCount"] = unread_map.get(unread_key, 0)

                chat_list.append(conv)

            # Sort by last message time (most recent first), but keep global at top
            non_global = [c for c in chat_list if c.get("id") != "global"]
            global_chat = [c for c in chat_list if c.get("id") == "global"]
            
            # Sort with None values at the end
            non_global.sort(key=lambda x: x.get("lastMessageTime") or 0, reverse=True)
            chat_list = global_chat + non_global

            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({"chats": chat_list}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_chat_list: {e}")
            import traceback
            traceback.print_exc()
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({"error": str(e)}).encode('utf-8'))
    # ── CHAT LIST STREAM HANDLER - SSE for real-time chat list updates
    def handle_chat_list_stream(self):
        username = get_username_from_cookie(self)
        if not username:
            self.send_error(401, 'Not authenticated')
            return

        conn_id = None
        room = f'chat_list_{username}'  # User-specific room for chat list updates

        try:
            self.send_response(200)
            self.send_header('Content-Type', 'text/event-stream')
            self.send_header('Cache-Control', 'no-cache')
            self.send_header('Connection', 'keep-alive')
            self.end_headers()

            conn_id = uuid.uuid4()
            with sub_lock:
                sse_subscribers.setdefault(room, []).append((self, conn_id))

            # Send initial chat list
            try:
                conv_map = load_conversation_map()
                conversations = conv_map.get("conversations", {})
                user_convs = conv_map.get("userConversations", {}).get(username, [])
                unread_map = conv_map.get("unreadMessages", {})

                chat_list = []

                # Always include global chat first
                if "global" in conversations:
                    global_conv = conversations["global"].copy()
                    global_msgs = load_json(os.path.join(DATA_DIR, 'messages', 'global.json'), [])
                    if global_msgs:
                        last_msg = global_msgs[-1]
                        global_conv["lastMessage"] = last_msg.get("content", "")[:50]
                        global_conv["lastMessageTime"] = last_msg.get("ts")
                        global_conv["lastMessageFrom"] = last_msg.get("from")

                    global_unread_key = f"global_{username}"
                    global_conv["unreadCount"] = unread_map.get(global_unread_key, 0)
                    chat_list.append(global_conv)

                # Add user's other conversations
                for conv_id in user_convs:
                    if conv_id == "global":
                        continue

                    if conv_id not in conversations:
                        continue

                    conv = conversations[conv_id].copy()

                    if conv.get("type") == "private":
                        msg_path = os.path.join(DATA_DIR, 'private', f'{conv_id}.json')
                        msgs = load_json(msg_path, [])
                        if msgs:
                            last_msg = msgs[-1]
                            conv["lastMessage"] = last_msg.get("content", "")[:50]
                            conv["lastMessageTime"] = last_msg.get("ts")
                            conv["lastMessageFrom"] = last_msg.get("from")

                        unread_key = f"{conv_id}_{username}"
                        conv["unreadCount"] = unread_map.get(unread_key, 0)

                    elif conv.get("type") == "group":
                        msg_path = os.path.join(DATA_DIR, 'groups', f'{conv.get("name")}.json')
                        msgs = load_json(msg_path, [])
                        if msgs:
                            last_msg = msgs[-1]
                            conv["lastMessage"] = last_msg.get("content", "")[:50]
                            conv["lastMessageTime"] = last_msg.get("ts")
                            conv["lastMessageFrom"] = last_msg.get("from")

                        unread_key = f"{conv_id}_{username}"
                        conv["unreadCount"] = unread_map.get(unread_key, 0)

                    chat_list.append(conv)

                # Sort by last message time
                non_global = [c for c in chat_list if c.get("id") != "global"]
                global_chat = [c for c in chat_list if c.get("id") == "global"]
                non_global.sort(key=lambda x: x.get("lastMessageTime") or 0, reverse=True)
                chat_list = global_chat + non_global

                # Send initial data
                self.wfile.write(f"data: {json.dumps({'chats': chat_list})}\n\n".encode('utf-8'))
                self.wfile.flush()
            except Exception as e:
                print(f"Error sending initial chat list: {e}")

            # Keep connection alive
            try:
                while True:
                    time.sleep(0.5)
                    if self.wfile.closed:
                        break
            except Exception as e:
                if not _is_benign_disconnect(e):
                    print(f"Error in chat list stream keep-alive: {e}")

        except Exception as e:
            print(f"Critical error in handle_chat_list_stream: {e}")
            import traceback
            traceback.print_exc()
        finally:
            self.close_connection = True
            if conn_id and room:
                try:
                    with sub_lock:
                        subs = sse_subscribers.get(room, [])
                        sse_subscribers[room] = [s for s in subs if s[1] != conn_id]
                    print(f"Cleaned up chat list subscriber {conn_id}")
                except Exception as e:
                    print(f"Error cleaning up chat list subscriber: {e}")


    # ── START CHAT HANDLER - creates a new private conversation
    def handle_start_chat(self, target_user):
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_response(401)
                self.end_headers()
                return

            if username == target_user:
                self.send_error(400, 'Cannot start chat with yourself')
                return

            # Create or get the conversation
            conv_id = get_or_create_private_conversation(username, target_user)

            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({
                "success": True,
                "conversationId": conv_id,
                "participants": sorted([username, target_user])
            }).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_start_chat: {e}")
            self.send_error(500, str(e))

    # ── ALL USERS HANDLER - returns list of all users
    def handle_all_users(self):
        try:
            users_file = os.path.join(STATIC_DIR, 'users.json')
            all_users = load_json(users_file, [])

            username = get_username_from_cookie(self)
            # Filter out current user
            other_users = [u for u in all_users if u != username]

            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({"users": other_users}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_all_users: {e}")
            self.send_error(500, str(e))

    def handle_get_stories(self):
        """Get all active stories (not expired)"""
        try:
            stories_file = os.path.join(DATA_DIR, 'stories.json')
            all_stories = load_json(stories_file, [])
            
            # Filter out expired stories (24 hours)
            now = time.time()
            active_stories = [s for s in all_stories if s.get('expiresAt', 0) > now]
            
            # Save back without expired stories
            if len(active_stories) < len(all_stories):
                save_json(stories_file, active_stories)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'stories': active_stories}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_get_stories: {e}")
            self.send_error(500, str(e))

    def handle_upload_story(self):
        """Upload a new story"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            story_type = data.get('type')  # 'image' or 'video'
            url = data.get('url')
            
            if not story_type or not url:
                self.send_error(400, 'Type and URL required')
                return
            
            # Create story object
            story = {
                'id': str(uuid.uuid4()),
                'user': username,
                'type': story_type,
                'url': url,
                'timestamp': time.time(),
                'expiresAt': time.time() + (24 * 60 * 60)  # 24 hours
            }
            
            # Load existing stories
            stories_file = os.path.join(DATA_DIR, 'stories.json')
            stories = load_json(stories_file, [])
            
            # Add new story
            stories.append(story)
            save_json(stories_file, stories)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'story': story}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_upload_story: {e}")
            self.send_error(500, str(e))

    def handle_delete_story(self):
        """Delete a story"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            story_id = data.get('storyId')
            if not story_id:
                self.send_error(400, 'Story ID required')
                return
            
            # Load stories
            stories_file = os.path.join(DATA_DIR, 'stories.json')
            stories = load_json(stories_file, [])
            
            # Find and remove story (only owner can delete)
            for i, story in enumerate(stories):
                if story.get('id') == story_id and story.get('user') == username:
                    stories.pop(i)
                    save_json(stories_file, stories)
                    
                    self.send_response(200)
                    self.send_header('Content-Type', 'application/json')
                    self.end_headers()
                    self.wfile.write(json.dumps({'success': True}).encode('utf-8'))
                    return
            
            self.send_error(403, 'Story not found or not owned by user')
        except Exception as e:
            print(f"Error in handle_delete_story: {e}")
            self.send_error(500, str(e))

    # ── CREATE GROUP HANDLER - creates a new group
    def handle_create_group(self):
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return

            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)

            group_name = data.get('groupName', '').strip()
            members = data.get('members', [])

            if not group_name:
                self.send_error(400, 'Group name required')
                return

            if not isinstance(members, list) or len(members) == 0:
                self.send_error(400, 'At least one member required')
                return

            # Ensure creator is in the group
            if username not in members:
                members.append(username)

            # Load existing groups
            groups = load_groups()

            # Check if group already exists
            if group_name in groups:
                self.send_error(400, 'Group already exists')
                return

            # Add new group
            groups[group_name] = members
            save_groups(groups)

            # Create empty message file for the group
            group_msg_path = os.path.join(DATA_DIR, 'groups', f'{group_name}.json')
            save_json(group_msg_path, [])

            # Update conversation map
            conv_map = load_conversation_map()
            conv_id = f'group_{group_name}'
            conv_map.setdefault("conversations", {})[conv_id] = {
                "id": conv_id,
                "type": "group",
                "name": group_name,
                "participants": members,
                "createdBy": username,
                "createdAt": time.time()
            }

            # Add conversation to each member's list
            for member in members:
                conv_map.setdefault("userConversations", {}).setdefault(member, []).append(conv_id)

            save_conversation_map(conv_map)

            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({"success": True, "groupName": group_name}).encode('utf-8'))

        except json.JSONDecodeError:
            self.send_error(400, 'Invalid JSON')
        except Exception as e:
            print(f"Error in handle_create_group: {e}")
            import traceback
            traceback.print_exc()
            self.send_error(500, str(e))

    # ── PERSONAL PAGE HANDLER - get/post personal page content
    def handle_personal_page(self, query):
        try:
            qs = parse_qs(query)
            username = qs.get('user', [None])[0]
            
            if not username:
                self.send_error(400, 'User parameter required')
                return
            
            if self.command == 'GET':
                self.handle_get_personal_page(username)
            elif self.command == 'POST':
                self.handle_post_personal_page(username)
            else:
                self.send_error(405, 'Method not allowed')
        except Exception as e:
            print(f"Error in handle_personal_page: {e}")
            import traceback
            traceback.print_exc()
            self.send_error(500, str(e))

    def handle_get_personal_page(self, username):
        """Get personal page content for a user"""
        try:
            page_path = os.path.join(DATA_DIR, 'profiles', username, 'page.json')
            page_content = load_json(page_path, [])
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({"posts": page_content}).encode('utf-8'))
        except Exception as e:
            print(f"Error getting personal page: {e}")
            self.send_error(500, str(e))

    def handle_post_personal_page(self, target_user):
        """Post content to personal page (only owner can post)"""
        try:
            current_user = get_username_from_cookie(self)
            if not current_user:
                self.send_error(401, 'Not authenticated')
                return
            
            # Only the owner can post to their page
            if current_user != target_user:
                self.send_error(403, 'You can only post to your own page')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            action = data.get('action')
            
            if action == 'add':
                self.add_personal_post(target_user, data)
            elif action == 'remove':
                self.remove_personal_post(target_user, data)
            elif action == 'edit':
                self.edit_personal_post(target_user, data)
            else:
                self.send_error(400, 'Invalid action')
        except json.JSONDecodeError:
            self.send_error(400, 'Invalid JSON')
        except Exception as e:
            print(f"Error posting to personal page: {e}")
            import traceback
            traceback.print_exc()
            self.send_error(500, str(e))

    def add_personal_post(self, username, data):
        """Add a new post to personal page"""
        try:
            content_type = data.get('type')  # 'text', 'image', 'video', 'music'
            content = data.get('content', '')
            
            if not content_type or not content:
                self.send_error(400, 'Type and content required')
                return
            
            # Create profile directory if needed
            profile_dir = os.path.join(DATA_DIR, 'profiles', username)
            os.makedirs(profile_dir, exist_ok=True)
            
            # Load existing posts
            page_path = os.path.join(profile_dir, 'page.json')
            posts = load_json(page_path, [])
            
            # Create new post
            post = {
                'id': str(uuid.uuid4()),
                'type': content_type,
                'content': content,
                'timestamp': time.time(),
                'edited': False
            }
            
            posts.append(post)
            save_json(page_path, posts)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({"success": True, "post": post}).encode('utf-8'))
        except Exception as e:
            print(f"Error adding personal post: {e}")
            self.send_error(500, str(e))

    def remove_personal_post(self, username, data):
        """Remove a post from personal page"""
        try:
            post_id = data.get('postId')
            if not post_id:
                self.send_error(400, 'Post ID required')
                return
            
            profile_dir = os.path.join(DATA_DIR, 'profiles', username)
            page_path = os.path.join(profile_dir, 'page.json')
            posts = load_json(page_path, [])
            
            # Remove post
            posts = [p for p in posts if p.get('id') != post_id]
            save_json(page_path, posts)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({"success": True}).encode('utf-8'))
        except Exception as e:
            print(f"Error removing personal post: {e}")
            self.send_error(500, str(e))

    def edit_personal_post(self, username, data):
        """Edit a post on personal page"""
        try:
            post_id = data.get('postId')
            new_content = data.get('content')
            
            if not post_id or not new_content:
                self.send_error(400, 'Post ID and content required')
                return
            
            profile_dir = os.path.join(DATA_DIR, 'profiles', username)
            page_path = os.path.join(profile_dir, 'page.json')
            posts = load_json(page_path, [])
            
            # Edit post
            for post in posts:
                if post.get('id') == post_id:
                    post['content'] = new_content
                    post['edited'] = True
                    post['editedAt'] = time.time()
                    break
            
            save_json(page_path, posts)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({"success": True}).encode('utf-8'))
        except Exception as e:
            print(f"Error editing personal post: {e}")
            self.send_error(500, str(e))


    # ── POST ------------------------------------------------------------
    def do_POST(self):
        parsed = urlparse(self.path)

        if parsed.path == '/login':
            self.handle_login()
        elif parsed.path == '/signup':
            self.handle_signup()
        elif parsed.path == '/logout':
            self.handle_logout()
        elif parsed.path == '/upload':
            self.handle_upload()
        elif parsed.path == '/send':
            self.handle_send()
        elif parsed.path == '/mark_read':
            self.handle_mark_read()
        elif parsed.path == '/invite_user':
            self.handle_invite_user()
        elif parsed.path == '/edit_message':
            self.handle_edit_message()
        elif parsed.path == '/delete_message':
            self.handle_delete_message()
        elif parsed.path == '/call_join':
            self.handle_call_join()
        elif parsed.path == '/call_leave':
            self.handle_call_leave()
        elif parsed.path == '/call_signal':
            self.handle_call_signal()
        elif parsed.path == '/send_announcement':
            self.handle_send_announcement()
        elif parsed.path == '/dismiss_announcement':
            self.handle_dismiss_announcement()
        elif parsed.path == '/pinox/post':
            self.handle_pinox_create_post()
        elif parsed.path == '/pinox/like':
            self.handle_pinox_like()
        elif parsed.path == '/pinox/comment':
            self.handle_pinox_comment()
        elif parsed.path == '/vidinox/video':
            self.handle_vidinox_create_video()
        elif parsed.path == '/vidinox/like':
            self.handle_vidinox_like()
        elif parsed.path == '/vidinox/comment':
            self.handle_vidinox_comment()
        elif parsed.path == '/vidinox/view':
            self.handle_vidinox_view()
        elif parsed.path == '/animox/video':
            self.handle_animox_create_video()
        elif parsed.path == '/animox/like':
            self.handle_animox_like()
        elif parsed.path == '/animox/comment':
            self.handle_animox_comment()
        elif parsed.path == '/animox/view':
            self.handle_animox_view()
        elif parsed.path == '/spotinox/track':
            self.handle_spotinox_create_track()
        elif parsed.path == '/spotinox/like':
            self.handle_spotinox_like()
        elif parsed.path == '/spotinox/playlist':
            self.handle_spotinox_create_playlist()
        elif parsed.path.startswith('/spotinox/playlist/') and '/add' in parsed.path:
            playlist_id = parsed.path.split('/')[3]
            self.handle_spotinox_add_to_playlist(playlist_id)
        elif parsed.path.startswith('/spotinox/playlist/') and '/remove' in parsed.path:
            playlist_id = parsed.path.split('/')[3]
            self.handle_spotinox_remove_from_playlist(playlist_id)
        elif parsed.path == '/tweetox/tweet':
            self.handle_tweetox_create_tweet()
        elif parsed.path == '/tweetox/like':
            self.handle_tweetox_like()
        elif parsed.path == '/tweetox/comment':
            self.handle_tweetox_comment()
        elif parsed.path == '/quotox/quote':
            self.handle_quotox_create_quote()
        elif parsed.path == '/quotox/like':
            self.handle_quotox_like()
        elif parsed.path == '/ideaox/idea':
            self.handle_ideaox_create_idea()
        elif parsed.path == '/ideaox/vote':
            self.handle_ideaox_vote()
        elif parsed.path.startswith('/profile/'):
            user = parsed.path.split('/')[-1]
            self.handle_profile_post(user)
        elif parsed.path.startswith('/personal_page'):
            qs = parsed.query
            self.handle_personal_page(qs)
        elif parsed.path == '/create_group':
            self.handle_create_group()
        elif parsed.path == '/upload_story':
            self.handle_upload_story()
        elif parsed.path == '/delete_story':
            self.handle_delete_story()
        else:
            self.send_error(404)

#  NEW: GET /profile/<user>  – returns {bio, picture, editable, showOnline, displayName, colorDark, colorLight}
# --------------------------------------------------------------------
    def handle_profile_get(self, user):
        profile_path = os.path.join(DATA_DIR, 'profiles', user, 'user.json')

        if not os.path.exists(profile_path):
            # If the file does not exist yet, return empty defaults
            profile = {'bio': '', 'picture': '', 'showOnline': True, 'displayName': ''}
        else:
            with open(profile_path, 'r', encoding='utf-8') as f:
                profile = json.load(f)
                # Ensure showOnline exists (default to True)
                if 'showOnline' not in profile:
                    profile['showOnline'] = True
                # Ensure displayName exists
                if 'displayName' not in profile:
                    profile['displayName'] = ''

        # Get user colors
        colors = load_json(os.path.join(STATIC_DIR, 'user_colors.json'), {'dark': {}, 'light': {}})
        profile['colorDark'] = colors.get('dark', {}).get(user, '#3a3a4b')
        profile['colorLight'] = colors.get('light', {}).get(user, '#e8e8e8')

        # Determine if the logged‑in user is the owner
        current_user = get_username_from_cookie(self)
        editable = (current_user == user)

        profile['editable'] = editable
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(json.dumps(profile).encode('utf-8'))


    # --------------------------------------------------------------------
    #  NEW: POST /profile/<user> – update bio + picture + showOnline + password + displayName + colors
    # --------------------------------------------------------------------
    def handle_profile_post(self, user):
        # Only allow the owner to edit
        current_user = get_username_from_cookie(self)
        if current_user != user:
            self.send_error(403, 'Forbidden')
            return

        length = int(self.headers.get('Content-Length', 0))
        body   = self.rfile.read(length).decode('utf-8')
        try:
            data = json.loads(body)
        except json.JSONDecodeError:
            self.send_error(400, 'Invalid JSON')
            return

        bio     = data.get('bio', '')
        picture = data.get('picture', '')
        show_online = data.get('showOnline', True)
        password = data.get('password')
        display_name = data.get('displayName', '')
        color_dark = data.get('colorDark', '#3a3a4b')
        color_light = data.get('colorLight', '#e8e8e8')

        # Create directories if they don't exist
        profile_dir = os.path.join(DATA_DIR, 'profiles', user)
        os.makedirs(profile_dir, exist_ok=True)
        profile_path = os.path.join(profile_dir, 'user.json')

        # Persist the profile data
        with open(profile_path, 'w', encoding='utf-8') as f:
            json.dump({
                'bio': bio, 
                'picture': picture,
                'showOnline': show_online,
                'displayName': display_name
            }, f, indent=2)

        # Update display name in user_names.json
        user_names = load_json(os.path.join(STATIC_DIR, 'user_names.json'), {})
        if display_name:
            user_names[user] = display_name
        elif user in user_names:
            del user_names[user]
        save_json(os.path.join(STATIC_DIR, 'user_names.json'), user_names)

        # Update colors in user_colors.json
        colors = load_json(os.path.join(STATIC_DIR, 'user_colors.json'), {'dark': {}, 'light': {}})
        if 'dark' not in colors:
            colors['dark'] = {}
        if 'light' not in colors:
            colors['light'] = {}
        
        colors['dark'][user] = color_dark
        colors['light'][user] = color_light
        save_json(os.path.join(STATIC_DIR, 'user_colors.json'), colors)

        # Handle password if provided
        if password:
            passwords = load_passwords()
            # Simple hash (in production, use proper hashing like bcrypt)
            import hashlib
            hashed = hashlib.sha256(password.encode()).hexdigest()
            passwords[user] = hashed
            save_passwords(passwords)

        self.send_response(200)
        self.end_headers()

    # ---------- LOGIN ----------
    def handle_login(self):
        length = int(self.headers.get('Content-Length', 0))
        body = self.rfile.read(length).decode('utf-8')
        data = parse_qs(body)
        username = (data.get('username', [None])[0] or '').strip()
        password = data.get('password', [''])[0] or ''
        wants_json = _wants_json_response(self)

        if not username:
            if wants_json:
                _auth_json_response(self, 400, {'error': 'نام کاربری الزامی است'})
            else:
                _auth_redirect(self, '/index.html?error=' + quote('نام کاربری الزامی است'))
            return

        allowed = load_json(USERS_FILE, [])
        if username not in allowed:
            if wants_json:
                _auth_json_response(self, 403, {'error': 'نام کاربری یافت نشد'})
            else:
                _auth_redirect(self, '/index.html?error=' + quote('نام کاربری یافت نشد'))
            return

        passwords = load_passwords()
        if username in passwords:
            hashed = hashlib.sha256(password.encode()).hexdigest()
            if hashed != passwords[username]:
                if wants_json:
                    _auth_json_response(self, 403, {'error': 'رمز عبور اشتباه است'})
                else:
                    _auth_redirect(self, '/index.html?error=' + quote('رمز عبور اشتباه است'))
                return

        sid = new_session(username)
        cookie = f'{SESSION_COOKIE}={sid}; HttpOnly; Path=/'
        if wants_json:
            self.send_response(200)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Set-Cookie', cookie)
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'redirect': '/app.html'}, ensure_ascii=False).encode('utf-8'))
            return

        _auth_redirect(self, '/app.html', cookie)

    # ---------- SIGNUP ----------
    def handle_signup(self):
        length = int(self.headers.get('Content-Length', 0))
        body = self.rfile.read(length).decode('utf-8')
        data = parse_qs(body)
        username = (data.get('username', [None])[0] or '').strip()
        password = data.get('password', [''])[0] or ''
        phone = (data.get('phone', [''])[0] or '').strip()
        wants_json = _wants_json_response(self)

        def respond_error(status, message):
            if wants_json:
                _auth_json_response(self, status, {'error': message})
            else:
                _auth_redirect(self, '/signup.html?error=' + quote(message))

        if not username or not password:
            respond_error(400, 'نام کاربری و رمز عبور الزامی هستند')
            return

        if not USERNAME_RE.match(username):
            respond_error(400, 'نام کاربری باید ۳ تا ۳۲ کاراکتر و فقط شامل حروف، عدد، _ . - باشد')
            return

        if len(password) < 4:
            respond_error(400, 'رمز عبور باید حداقل ۴ کاراکتر باشد')
            return

        if phone and not PHONE_RE.match(phone):
            respond_error(400, 'شماره تلفن نامعتبر است')
            return

        users = load_json(USERS_FILE, [])
        if username in users:
            respond_error(409, 'این نام کاربری قبلاً ثبت شده است')
            return

        users.append(username)
        save_json(USERS_FILE, users)

        passwords = load_passwords()
        passwords[username] = hashlib.sha256(password.encode()).hexdigest()
        save_passwords(passwords)

        _create_user_profile(username, phone)
        _assign_user_colors(username)

        sid = new_session(username)
        cookie = f'{SESSION_COOKIE}={sid}; HttpOnly; Path=/'

        if wants_json:
            self.send_response(200)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Set-Cookie', cookie)
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'redirect': '/app.html'}, ensure_ascii=False).encode('utf-8'))
            return

        _auth_redirect(self, '/app.html', cookie)

    # ---------- LOGOUT ----------
    def handle_logout(self):
        # Get session cookie
        cookie = self.headers.get('Cookie')
        if cookie:
            for part in cookie.split(';'):
                name, _, value = part.strip().partition('=')
                if name == SESSION_COOKIE:
                    # Remove session
                    if value in sessions:
                        del sessions[value]
                    break
        
        # Clear cookie and redirect to login
        self.send_response(302)
        self.send_header('Set-Cookie', f'{SESSION_COOKIE}=; HttpOnly; Path=/; Max-Age=0')
        self.send_header('Location', '/index.html')
        self.end_headers()

#__INVITE USER HANDLER - adds a new user to the system
    # ── MARK READ HANDLER - marks messages as read in a conversation
    def handle_mark_read(self):
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_response(401)
                self.end_headers()
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            conv_id = data.get('conversationId')
            if not conv_id:
                self.send_error(400, 'Conversation ID required')
                return
            
            # Mark all messages as read for this user in this conversation
            conv_map = load_conversation_map()
            unread_key = f"{conv_id}_{username}"
            
            if unread_key in conv_map.get("unreadMessages", {}):
                conv_map["unreadMessages"][unread_key] = 0
                save_conversation_map(conv_map)
                
                # Broadcast chat list update to this user only
                broadcast_chat_list_update(conv_id, username)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({"success": True}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_mark_read: {e}")
            self.send_error(500, str(e))

    def handle_invite_user(self):
        try:
            current_user = get_username_from_cookie(self)
            if not current_user:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            new_username = data.get('username', '').strip()
            
            if not new_username:
                self.send_error(400, 'Username required')
                return
            
            # Validate username format
            import re
            if not re.match(r'^[a-zA-Z0-9_.-]+$', new_username):
                self.send_error(400, 'Invalid username format')
                return
            
            # Load existing users
            users = load_json(USERS_FILE, [])
            
            if new_username in users:
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({'message': 'User already exists'}).encode('utf-8'))
                return
            
            # Add new user
            users.append(new_username)
            save_json(USERS_FILE, users)
            
            # Generate random dark colors for the new user
            import random
            def random_dark_color():
                # Generate a dark color (low RGB values)
                r = random.randint(0, 100)
                g = random.randint(0, 100)
                b = random.randint(0, 100)
                return f'#{r:02x}{g:02x}{b:02x}'
            
            def random_light_color():
                # Generate a light color (high RGB values)
                r = random.randint(200, 255)
                g = random.randint(200, 255)
                b = random.randint(200, 255)
                return f'#{r:02x}{g:02x}{b:02x}'
            
            # Add colors
            colors = load_json(os.path.join(STATIC_DIR, 'user_colors.json'), {'dark': {}, 'light': {}})
            if 'dark' not in colors:
                colors['dark'] = {}
            if 'light' not in colors:
                colors['light'] = {}
            
            colors['dark'][new_username] = random_dark_color()
            colors['light'][new_username] = random_light_color()
            save_json(os.path.join(STATIC_DIR, 'user_colors.json'), colors)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'message': f'User {new_username} invited successfully!'}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_invite_user: {e}")
            self.send_error(500, str(e))

#__EDIT MESSAGE HANDLER - edits a message
    def handle_edit_message(self):
        try:
            current_user = get_username_from_cookie(self)
            if not current_user:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            message_id = data.get('messageId')
            new_content = data.get('newContent', '').strip()
            room = data.get('room', 'global')
            
            if not message_id or not new_content:
                self.send_error(400, 'Message ID and content required')
                return
            
            # Get message file path
            path = get_message_path(room, room if room != 'global' else None)
            messages = load_json(path, [])
            
            # Find and update the message
            message_found = False
            for msg in messages:
                if msg.get('id') == message_id:
                    # Verify ownership
                    if msg.get('from') != current_user:
                        self.send_error(403, 'Not authorized to edit this message')
                        return
                    
                    # Only allow editing text messages
                    if msg.get('type') != 'text':
                        self.send_error(400, 'Can only edit text messages')
                        return
                    
                    # Update message
                    msg['content'] = new_content
                    msg['edited'] = True
                    msg['editedAt'] = time.time()
                    message_found = True
                    break
            
            if not message_found:
                self.send_error(404, 'Message not found')
                return
            
            # Save updated messages
            save_json(path, messages)
            
            # Broadcast update to all connected clients
            broadcast(room, {
                'type': 'message_edited',
                'messageId': message_id,
                'newContent': new_content,
                'edited': True
            })
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_edit_message: {e}")
            self.send_error(500, str(e))

#__DELETE MESSAGE HANDLER - deletes a message
    def handle_delete_message(self):
        try:
            current_user = get_username_from_cookie(self)
            if not current_user:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            message_id = data.get('messageId')
            room = data.get('room', 'global')
            
            if not message_id:
                self.send_error(400, 'Message ID required')
                return
            
            # Get message file path
            path = get_message_path(room, room if room != 'global' else None)
            messages = load_json(path, [])
            
            # Find and delete the message
            message_found = False
            for i, msg in enumerate(messages):
                if msg.get('id') == message_id:
                    # Verify ownership
                    if msg.get('from') != current_user:
                        self.send_error(403, 'Not authorized to delete this message')
                        return
                    
                    # Remove message
                    messages.pop(i)
                    message_found = True
                    break
            
            if not message_found:
                self.send_error(404, 'Message not found')
                return
            
            # Save updated messages
            save_json(path, messages)
            
            # Broadcast deletion to all connected clients
            broadcast(room, {
                'type': 'message_deleted',
                'messageId': message_id
            })
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_delete_message: {e}")
            self.send_error(500, str(e))

#__CALL JOIN HANDLER - user joins a voice call
    def handle_call_join(self):
        try:
            current_user = get_username_from_cookie(self)
            if not current_user:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            room = data.get('room', 'global')
            
            with call_lock:
                if room not in active_calls:
                    active_calls[room] = set()
                active_calls[room].add(current_user)
                participants = list(active_calls[room])
            
            # Broadcast to room that user joined
            broadcast(room, {
                'type': 'call_user_joined',
                'username': current_user,
                'participants': participants
            })
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({
                'success': True,
                'participants': participants
            }).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_call_join: {e}")
            self.send_error(500, str(e))

#__CALL LEAVE HANDLER - user leaves a voice call
    def handle_call_leave(self):
        try:
            current_user = get_username_from_cookie(self)
            if not current_user:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            room = data.get('room', 'global')
            
            with call_lock:
                if room in active_calls:
                    active_calls[room].discard(current_user)
                    if not active_calls[room]:
                        del active_calls[room]
                    participants = list(active_calls.get(room, set()))
                else:
                    participants = []
            
            # Broadcast to room that user left
            broadcast(room, {
                'type': 'call_user_left',
                'username': current_user,
                'participants': participants
            })
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({
                'success': True,
                'participants': participants
            }).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_call_leave: {e}")
            self.send_error(500, str(e))

#__CALL SIGNAL HANDLER - WebRTC signaling (SDP/ICE)
    def handle_call_signal(self):
        try:
            current_user = get_username_from_cookie(self)
            if not current_user:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            room = data.get('room', 'global')
            target_user = data.get('targetUser')
            signal_type = data.get('signalType')  # 'offer', 'answer', 'ice'
            signal_data = data.get('signalData')
            
            if not target_user or not signal_type or not signal_data:
                self.send_error(400, 'Missing required fields')
                return
            
            # Broadcast signal to target user
            broadcast(room, {
                'type': 'call_signal',
                'fromUser': current_user,
                'targetUser': target_user,
                'signalType': signal_type,
                'signalData': signal_data
            })
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_call_signal: {e}")
            self.send_error(500, str(e))

#__SEND ANNOUNCEMENT HANDLER - sends a new announcement
    def handle_send_announcement(self):
        try:
            current_user = get_username_from_cookie(self)
            if not current_user:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            title = data.get('title', '').strip()
            message = data.get('message', '').strip()
            
            if not title or not message:
                self.send_error(400, 'Title and message required')
                return
            
            # Check cooldown (30 minutes = 1800 seconds)
            global announcement_cooldowns, current_announcement, dismissed_announcements
            
            with announcement_lock:
                # Dev user has no cooldown
                if current_user != 'dev':
                    last_announcement = announcement_cooldowns.get(current_user, 0)
                    time_since_last = time.time() - last_announcement
                    cooldown_time = 1800  # 30 minutes
                    
                    if time_since_last < cooldown_time:
                        remaining = int(cooldown_time - time_since_last)
                        self.send_response(429)  # Too Many Requests
                        self.send_header('Content-Type', 'application/json')
                        self.end_headers()
                        self.wfile.write(json.dumps({
                            'error': 'Cooldown active',
                            'remaining': remaining
                        }).encode('utf-8'))
                        return
                
                # Create announcement
                announcement_id = str(uuid.uuid4())
                announcement = {
                    'id': announcement_id,
                    'title': title,
                    'message': message,
                    'from': current_user,
                    'timestamp': time.time()
                }
                
                # Set as current announcement
                current_announcement = announcement
                
                # Clear dismissed list for new announcement
                dismissed_announcements = {}
                
                # Update cooldown
                announcement_cooldowns[current_user] = time.time()
            
            # Broadcast to all rooms
            broadcast('global', {
                'type': 'new_announcement',
                'announcement': announcement
            })
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_send_announcement: {e}")
            self.send_error(500, str(e))

#__DISMISS ANNOUNCEMENT HANDLER - user dismisses announcement
    def handle_dismiss_announcement(self):
        try:
            current_user = get_username_from_cookie(self)
            if not current_user:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            announcement_id = data.get('announcementId')
            
            if not announcement_id:
                self.send_error(400, 'Announcement ID required')
                return
            
            global dismissed_announcements
            
            with announcement_lock:
                if current_user not in dismissed_announcements:
                    dismissed_announcements[current_user] = set()
                dismissed_announcements[current_user].add(announcement_id)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_dismiss_announcement: {e}")
            self.send_error(500, str(e))

    # ---------- CONFIG HANDLER ----------
    def handle_config(self):
        """Return server configuration for frontend"""
        try:
            config = {
                'HOST': PUBLIC_HOST,
                'PORT': PUBLIC_PORT,
                'PROTOCOL': PUBLIC_PROTOCOL,
                'BASE_URL': PUBLIC_BASE_URL,
                'FILES_URL': f'{PUBLIC_BASE_URL}/files',
                'ICONS_URL': f'{PUBLIC_BASE_URL}/icons'
            }
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'public, max-age=3600')  # Cache for 1 hour
            self.end_headers()
            self.wfile.write(json.dumps(config).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_config: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))

    # ---------- PINOX HANDLERS ----------
    def handle_pinox_posts(self):
        """Get all Pinox posts"""
        try:
            pinox_file = os.path.join(DATA_DIR, 'pinox', 'pinox.json')
            posts = load_json(pinox_file, [])
            
            # Sort by timestamp, newest first
            posts.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'posts': posts}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_pinox_posts: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_pinox_user_posts(self, username):
        """Get posts by specific user"""
        try:
            pinox_file = os.path.join(DATA_DIR, 'pinox', 'pinox.json')
            all_posts = load_json(pinox_file, [])
            
            # Filter posts by user
            user_posts = [p for p in all_posts if p.get('user') == username]
            user_posts.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'posts': user_posts}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_pinox_user_posts: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_pinox_post_detail(self, post_id):
        """Get single post detail"""
        try:
            pinox_file = os.path.join(DATA_DIR, 'pinox', 'pinox.json')
            posts = load_json(pinox_file, [])
            
            # Find post by ID
            post = next((p for p in posts if p.get('id') == post_id), None)
            
            if post:
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Cache-Control', 'no-cache')
                self.end_headers()
                self.wfile.write(json.dumps({'post': post}).encode('utf-8'))
            else:
                self.send_response(404)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({'error': 'Post not found'}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_pinox_post_detail: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_pinox_create_post(self):
        """Create new Pinox post"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            image = data.get('image')
            caption = data.get('caption', '').strip()
            
            if not image:
                self.send_error(400, 'Image required')
                return
            
            # Create post
            post_id = str(uuid.uuid4())
            post = {
                'id': post_id,
                'user': username,
                'image': image,
                'caption': caption,
                'timestamp': time.time(),
                'likes': [],
                'comments': []
            }
            
            # Save to pinox.json
            pinox_file = os.path.join(DATA_DIR, 'pinox', 'pinox.json')
            posts = load_json(pinox_file, [])
            posts.append(post)
            save_json(pinox_file, posts)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'post': post}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_pinox_create_post: {e}")
            self.send_error(500, str(e))
    
    def handle_pinox_like(self):
        """Like/unlike a post"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            post_id = data.get('postId')
            
            if not post_id:
                self.send_error(400, 'Post ID required')
                return
            
            # Load posts
            pinox_file = os.path.join(DATA_DIR, 'pinox', 'pinox.json')
            posts = load_json(pinox_file, [])
            
            # Find post
            post = next((p for p in posts if p.get('id') == post_id), None)
            
            if not post:
                self.send_error(404, 'Post not found')
                return
            
            # Toggle like
            if 'likes' not in post:
                post['likes'] = []
            
            if username in post['likes']:
                post['likes'].remove(username)
                liked = False
            else:
                post['likes'].append(username)
                liked = True
            
            # Save
            save_json(pinox_file, posts)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({
                'success': True,
                'liked': liked,
                'likes': len(post['likes'])
            }).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_pinox_like: {e}")
            self.send_error(500, str(e))
    
    def handle_pinox_comment(self):
        """Add comment to post"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            post_id = data.get('postId')
            comment_text = data.get('comment', '').strip()
            
            if not post_id or not comment_text:
                self.send_error(400, 'Post ID and comment required')
                return
            
            # Load posts
            pinox_file = os.path.join(DATA_DIR, 'pinox', 'pinox.json')
            posts = load_json(pinox_file, [])
            
            # Find post
            post = next((p for p in posts if p.get('id') == post_id), None)
            
            if not post:
                self.send_error(404, 'Post not found')
                return
            
            # Add comment
            if 'comments' not in post:
                post['comments'] = []
            
            comment = {
                'id': str(uuid.uuid4()),
                'user': username,
                'text': comment_text,
                'timestamp': time.time()
            }
            
            post['comments'].append(comment)
            
            # Save
            save_json(pinox_file, posts)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({
                'success': True,
                'comment': comment
            }).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_pinox_comment: {e}")
            self.send_error(500, str(e))

    # ---------- VIDINOX HANDLERS ----------
    def handle_vidinox_videos(self):
        """Get all Vidinox videos"""
        try:
            vidinox_file = os.path.join(DATA_DIR, 'vidinox', 'videos.json')
            videos = load_json(vidinox_file, [])
            videos.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'videos': videos}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_vidinox_videos: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_vidinox_user_videos(self, username):
        """Get videos by specific user"""
        try:
            vidinox_file = os.path.join(DATA_DIR, 'vidinox', 'videos.json')
            all_videos = load_json(vidinox_file, [])
            user_videos = [v for v in all_videos if v.get('user') == username]
            user_videos.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'videos': user_videos}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_vidinox_user_videos: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_vidinox_video_detail(self, video_id):
        """Get single video detail"""
        try:
            vidinox_file = os.path.join(DATA_DIR, 'vidinox', 'videos.json')
            videos = load_json(vidinox_file, [])
            video = next((v for v in videos if v.get('id') == video_id), None)
            
            if video:
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Cache-Control', 'no-cache')
                self.end_headers()
                self.wfile.write(json.dumps({'video': video}).encode('utf-8'))
            else:
                self.send_response(404)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({'error': 'Video not found'}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_vidinox_video_detail: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_vidinox_create_video(self):
        """Create new Vidinox video"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            video = data.get('video')
            caption = data.get('caption', '').strip()
            duration = data.get('duration', 0)
            
            if not video:
                self.send_error(400, 'Video required')
                return
            
            video_id = str(uuid.uuid4())
            video_obj = {
                'id': video_id,
                'user': username,
                'video': video,
                'caption': caption,
                'duration': duration,
                'timestamp': time.time(),
                'likes': [],
                'comments': [],
                'views': 0
            }
            
            vidinox_file = os.path.join(DATA_DIR, 'vidinox', 'videos.json')
            videos = load_json(vidinox_file, [])
            videos.append(video_obj)
            save_json(vidinox_file, videos)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'video': video_obj}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_vidinox_create_video: {e}")
            self.send_error(500, str(e))
    
    def handle_vidinox_like(self):
        """Like/unlike a video"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            video_id = data.get('videoId')
            
            if not video_id:
                self.send_error(400, 'Video ID required')
                return
            
            vidinox_file = os.path.join(DATA_DIR, 'vidinox', 'videos.json')
            videos = load_json(vidinox_file, [])
            video = next((v for v in videos if v.get('id') == video_id), None)
            
            if not video:
                self.send_error(404, 'Video not found')
                return
            
            if 'likes' not in video:
                video['likes'] = []
            
            if username in video['likes']:
                video['likes'].remove(username)
                liked = False
            else:
                video['likes'].append(username)
                liked = True
            
            save_json(vidinox_file, videos)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'liked': liked, 'likes': len(video['likes'])}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_vidinox_like: {e}")
            self.send_error(500, str(e))
    
    def handle_vidinox_comment(self):
        """Add comment to video"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            video_id = data.get('videoId')
            comment_text = data.get('comment', '').strip()
            
            if not video_id or not comment_text:
                self.send_error(400, 'Video ID and comment required')
                return
            
            vidinox_file = os.path.join(DATA_DIR, 'vidinox', 'videos.json')
            videos = load_json(vidinox_file, [])
            video = next((v for v in videos if v.get('id') == video_id), None)
            
            if not video:
                self.send_error(404, 'Video not found')
                return
            
            if 'comments' not in video:
                video['comments'] = []
            
            comment = {
                'id': str(uuid.uuid4()),
                'user': username,
                'text': comment_text,
                'timestamp': time.time()
            }
            
            video['comments'].append(comment)
            save_json(vidinox_file, videos)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'comment': comment}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_vidinox_comment: {e}")
            self.send_error(500, str(e))
    
    def handle_vidinox_view(self):
        """Increment video view count"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            video_id = data.get('videoId')
            
            if not video_id:
                self.send_error(400, 'Video ID required')
                return
            
            vidinox_file = os.path.join(DATA_DIR, 'vidinox', 'videos.json')
            videos = load_json(vidinox_file, [])
            video = next((v for v in videos if v.get('id') == video_id), None)
            
            if not video:
                self.send_error(404, 'Video not found')
                return
            
            if 'views' not in video:
                video['views'] = 0
            
            video['views'] += 1
            save_json(vidinox_file, videos)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'views': video['views']}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_vidinox_view: {e}")
            self.send_error(500, str(e))

# ---------- animox HANDLERS ----------
    def handle_animox_videos(self):
        """Get all animox videos"""
        try:
            animox_file = os.path.join(DATA_DIR, 'animox', 'videos.json')
            videos = load_json(animox_file, [])
            videos.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'videos': videos}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_animox_videos: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_animox_user_videos(self, username):
        """Get videos by specific user"""
        try:
            animox_file = os.path.join(DATA_DIR, 'animox', 'videos.json')
            all_videos = load_json(animox_file, [])
            user_videos = [v for v in all_videos if v.get('user') == username]
            user_videos.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'videos': user_videos}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_animox_user_videos: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_animox_video_detail(self, video_id):
        """Get single video detail"""
        try:
            animox_file = os.path.join(DATA_DIR, 'animox', 'videos.json')
            videos = load_json(animox_file, [])
            video = next((v for v in videos if v.get('id') == video_id), None)
            
            if video:
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Cache-Control', 'no-cache')
                self.end_headers()
                self.wfile.write(json.dumps({'video': video}).encode('utf-8'))
            else:
                self.send_response(404)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({'error': 'Video not found'}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_animox_video_detail: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_animox_create_video(self):
        """Create new animox video"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            video = data.get('video')
            caption = data.get('caption', '').strip()
            duration = data.get('duration', 0)
            
            if not video:
                self.send_error(400, 'Video required')
                return
            
            video_id = str(uuid.uuid4())
            video_obj = {
                'id': video_id,
                'user': username,
                'video': video,
                'caption': caption,
                'duration': duration,
                'timestamp': time.time(),
                'likes': [],
                'comments': [],
                'views': 0
            }
            
            animox_file = os.path.join(DATA_DIR, 'animox', 'videos.json')
            videos = load_json(animox_file, [])
            videos.append(video_obj)
            save_json(animox_file, videos)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'video': video_obj}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_animox_create_video: {e}")
            self.send_error(500, str(e))
    
    def handle_animox_like(self):
        """Like/unlike a video"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            video_id = data.get('videoId')
            
            if not video_id:
                self.send_error(400, 'Video ID required')
                return
            
            animox_file = os.path.join(DATA_DIR, 'animox', 'videos.json')
            videos = load_json(animox_file, [])
            video = next((v for v in videos if v.get('id') == video_id), None)
            
            if not video:
                self.send_error(404, 'Video not found')
                return
            
            if 'likes' not in video:
                video['likes'] = []
            
            if username in video['likes']:
                video['likes'].remove(username)
                liked = False
            else:
                video['likes'].append(username)
                liked = True
            
            save_json(animox_file, videos)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'liked': liked, 'likes': len(video['likes'])}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_animox_like: {e}")
            self.send_error(500, str(e))
    
    def handle_animox_comment(self):
        """Add comment to video"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            video_id = data.get('videoId')
            comment_text = data.get('comment', '').strip()
            
            if not video_id or not comment_text:
                self.send_error(400, 'Video ID and comment required')
                return
            
            animox_file = os.path.join(DATA_DIR, 'animox', 'videos.json')
            videos = load_json(animox_file, [])
            video = next((v for v in videos if v.get('id') == video_id), None)
            
            if not video:
                self.send_error(404, 'Video not found')
                return
            
            if 'comments' not in video:
                video['comments'] = []
            
            comment = {
                'id': str(uuid.uuid4()),
                'user': username,
                'text': comment_text,
                'timestamp': time.time()
            }
            
            video['comments'].append(comment)
            save_json(animox_file, videos)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'comment': comment}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_animox_comment: {e}")
            self.send_error(500, str(e))
    
    def handle_animox_view(self):
        """Increment video view count"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            video_id = data.get('videoId')
            
            if not video_id:
                self.send_error(400, 'Video ID required')
                return
            
            animox_file = os.path.join(DATA_DIR, 'animox', 'videos.json')
            videos = load_json(animox_file, [])
            video = next((v for v in videos if v.get('id') == video_id), None)
            
            if not video:
                self.send_error(404, 'Video not found')
                return
            
            if 'views' not in video:
                video['views'] = 0
            
            video['views'] += 1
            save_json(animox_file, videos)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'views': video['views']}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_animox_view: {e}")
            self.send_error(500, str(e))


    # ---------- UPLOAD ----------
    def handle_upload(self):
        username = get_username_from_cookie(self)
        if not username:
            self.send_error(401, 'Not authenticated')
            return

        content_type = self.headers.get('Content-Type', '')
        if not content_type.startswith('multipart/form-data'):
            self.send_error(400, 'Invalid form')
            return

        boundary_match = re.search(r'boundary=(.+)', content_type)
        if not boundary_match:
            self.send_error(400, 'Missing boundary')
            return

        boundary = boundary_match.group(1).strip().encode('utf-8')
        remainbytes = int(self.headers.get('Content-Length', 0))
        if remainbytes <= 0 or remainbytes > MAX_UPLOAD_SIZE + 4096:
            self.send_error(413, 'File too large')
            return

        # ---- Read the first boundary line ----
        line = self.rfile.readline()
        remainbytes -= len(line)
        while line and not line.startswith(b'--' + boundary):
            line = self.rfile.readline()
            remainbytes -= len(line)

        # ---- Read the part headers ----
        part_headers = {}
        while True:
            line = self.rfile.readline()
            remainbytes -= len(line)
            if line == b'\r\n':
                break
            key, _, val = line.decode('utf-8', errors='replace').partition(':')
            part_headers[key.strip()] = val.strip()

        # ---- Extract the filename ----
        disposition = part_headers.get('Content-Disposition', '')
        fname = None
        for kv in disposition.split(';'):
            k, _, v = kv.strip().partition('=')
            if k == 'filename':
                fname = v.strip('"')
        if not fname:
            self.send_error(400, 'No filename')
            return

        rel_path = make_upload_rel_path(username, fname)
        filepath = resolve_file_path(rel_path)
        if not filepath:
            self.send_error(400, 'Invalid upload path')
            return

        os.makedirs(os.path.dirname(filepath), exist_ok=True)
        bytes_written = 0
        with open(filepath, 'wb') as f:
            preline = self.rfile.readline()
            remainbytes -= len(preline)
            while remainbytes > 0:
                line = self.rfile.readline()
                remainbytes -= len(line)
                if line.startswith(b'--' + boundary):
                    break
                bytes_written += len(preline)
                if bytes_written > MAX_UPLOAD_SIZE:
                    f.close()
                    try:
                        os.remove(filepath)
                    except OSError:
                        pass
                    self.send_error(413, 'File too large')
                    return
                f.write(preline)
                preline = line

        file_url = build_file_url(rel_path)
        resp = {
            'url': file_url,
            'path': rel_path,
            'filename': sanitize_filename(fname),
            'originalName': os.path.basename(fname),
            'size': bytes_written,
        }
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(json.dumps(resp).encode('utf-8'))

# --------- SEND ----------
    def handle_send(self):
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return

            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            try:
                data = json.loads(body)
            except json.JSONDecodeError:
                self.send_error(400, 'Invalid JSON')
                return

            msg_type = data.get('type')
            content = data.get('content')
            to_user = data.get('to')
            reply_to = data.get('replyTo')  # Get reply data
            
            if not msg_type or not content:
                self.send_error(400, 'Missing fields')
                return

            ts = time.time()
            msg = {'id': str(uuid.uuid4()), 'ts': ts,
                   'from': username, 'type': msg_type,
                   'content': content}
            
            # Add reply data if present
            if reply_to:
                msg['replyTo'] = reply_to
            
            if to_user:
                groups = load_groups()
                if to_user in groups:
                    # Group chat
                    msg['to'] = to_user
                    room = to_user
                    conv_id = to_user
                else:
                    # Private chat - use conversation ID
                    try:
                        msg['to'] = to_user
                        conv_id = get_or_create_private_conversation(username, to_user)
                        room = f'private_{conv_id}'  # Match the room name used in handle_stream
                    except Exception as e:
                        print(f"Error getting conversation ID: {e}")
                        self.send_error(500, 'Failed to send private message')
                        return
            else:
                room = 'global'
                conv_id = 'global'

            add_message(conv_id, msg)  # Store with conv_id, broadcast with room
            
            # Update conversation map with last message and unread tracking
            conv_map = load_conversation_map()
            if conv_id in conv_map.get("conversations", {}):
                conv_map["conversations"][conv_id]["lastMessage"] = content[:50]
                conv_map["conversations"][conv_id]["lastMessageTime"] = ts
                conv_map["conversations"][conv_id]["lastMessageFrom"] = username
                
                # Track unread messages for all participants except sender
                if conv_id.startswith("private_"):
                    # Private chat - mark as unread for the other user
                    participants = conv_map["conversations"][conv_id].get("participants", [])
                    for participant in participants:
                        if participant != username:
                            unread_key = f"{conv_id}_{participant}"
                            conv_map.setdefault("unreadMessages", {})[unread_key] = conv_map.get("unreadMessages", {}).get(unread_key, 0) + 1
                elif conv_id.startswith("group_"):
                    # Group chat - mark as unread for all members except sender
                    participants = conv_map["conversations"][conv_id].get("participants", [])
                    for participant in participants:
                        if participant != username:
                            unread_key = f"{conv_id}_{participant}"
                            conv_map.setdefault("unreadMessages", {})[unread_key] = conv_map.get("unreadMessages", {}).get(unread_key, 0) + 1
                elif conv_id == "global":
                    # Global chat - mark as unread for all users except sender
                    all_users = load_json(os.path.join(STATIC_DIR, 'users.json'), [])
                    for user in all_users:
                        if user != username:
                            unread_key = f"global_{user}"
                            conv_map.setdefault("unreadMessages", {})[unread_key] = conv_map.get("unreadMessages", {}).get(unread_key, 0) + 1
                
                save_conversation_map(conv_map)
            
            broadcast(room, msg)
            
            # Broadcast chat list update to all participants
            broadcast_chat_list_update(conv_id, username)
            
            self.send_response(200)
            self.end_headers()
        except Exception as e:
            print(f"Critical error in handle_send: {e}")
            import traceback
            traceback.print_exc()
            try:
                self.send_error(500, 'Internal server error')
            except:
                pass

    # --------- STREAM ----------
    def handle_stream(self, query):
        username = get_username_from_cookie(self)
        if not username:
            self.send_error(401, 'Not authenticated')
            return

        conn_id = None
        room = None
        
        try:
            qs = parse_qs(query)
            to_user = qs.get('to', [None])[0]

            if to_user:
                groups = load_groups()
                if to_user in groups:
                    room = to_user                     # group chat
                    path = get_message_path(room)
                else:
                    # Private chat - use conversation ID
                    try:
                        conv_id = get_conversation_id(username, to_user)
                        room = f'private_{conv_id}'
                        path = os.path.join(DATA_DIR, 'private', f'{conv_id}.json')
                    except Exception as e:
                        print(f"Error getting conversation ID for {username} and {to_user}: {e}")
                        self.send_error(500, 'Failed to establish private chat')
                        return
            else:
                room = 'global'
                path = get_message_path(room)

            self.send_response(200)
            self.send_header('Content-Type', 'text/event-stream')
            self.send_header('Cache-Control', 'no-cache')
            self.send_header('Connection', 'keep-alive')
            self.end_headers()

            conn_id = uuid.uuid4()
            with sub_lock:
                sse_subscribers.setdefault(room, []).append((self, conn_id))

            # Backlog (last 50)
            try:
                backlog = load_json(path, [])[-150:]
                for m in backlog:
                    try:
                        self.wfile.write(f"data: {json.dumps(m)}\n\n".encode('utf-8'))
                        self.wfile.flush()
                    except Exception as e:
                        if _is_benign_disconnect(e):
                            break
                        print(f"Error sending backlog message to room {room}: {e}")
                        break
            except Exception as e:
                print(f"Error loading backlog for room {room}: {e}")

            # Keep connection alive
            try:
                while True:
                    time.sleep(0.5)
                    if self.wfile.closed:
                        break
            except Exception as e:
                if not _is_benign_disconnect(e):
                    print(f"Error in stream keep-alive for room {room}: {e}")
                
        except Exception as e:
            print(f"Critical error in handle_stream: {e}")
            import traceback
            traceback.print_exc()
        finally:
            self.close_connection = True
            # Always clean up subscriber
            if conn_id and room:
                try:
                    with sub_lock:
                        subs = sse_subscribers.get(room, [])
                        sse_subscribers[room] = [s for s in subs if s[1] != conn_id]
                    print(f"Cleaned up subscriber {conn_id} from room {room}")
                except Exception as e:
                    print(f"Error cleaning up subscriber: {e}")

    # ---------- SPOTINOX HANDLERS ----------
    def handle_spotinox_tracks(self):
        """Get all Spotinox tracks"""
        try:
            spotinox_file = os.path.join(DATA_DIR, 'spotinox', 'tracks.json')
            tracks = load_json(spotinox_file, [])
            tracks.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'tracks': tracks}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_spotinox_tracks: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_spotinox_user_tracks(self, username):
        """Get tracks by specific user"""
        try:
            spotinox_file = os.path.join(DATA_DIR, 'spotinox', 'tracks.json')
            all_tracks = load_json(spotinox_file, [])
            user_tracks = [t for t in all_tracks if t.get('user') == username]
            user_tracks.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'tracks': user_tracks}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_spotinox_user_tracks: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_spotinox_track_detail(self, track_id):
        """Get single track detail"""
        try:
            spotinox_file = os.path.join(DATA_DIR, 'spotinox', 'tracks.json')
            tracks = load_json(spotinox_file, [])
            track = next((t for t in tracks if t.get('id') == track_id), None)
            
            if track:
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Cache-Control', 'no-cache')
                self.end_headers()
                self.wfile.write(json.dumps({'track': track}).encode('utf-8'))
            else:
                self.send_response(404)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({'error': 'Track not found'}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_spotinox_track_detail: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_spotinox_playlists(self):
        """Get all Spotinox playlists"""
        try:
            playlists_file = os.path.join(DATA_DIR, 'spotinox', 'playlists.json')
            playlists = load_json(playlists_file, [])
            playlists.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'playlists': playlists}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_spotinox_playlists: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_spotinox_playlist_detail(self, playlist_id):
        """Get playlist detail"""
        try:
            playlists_file = os.path.join(DATA_DIR, 'spotinox', 'playlists.json')
            playlists = load_json(playlists_file, [])
            playlist = next((p for p in playlists if p.get('id') == playlist_id), None)
            
            if playlist:
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Cache-Control', 'no-cache')
                self.end_headers()
                self.wfile.write(json.dumps({'playlist': playlist}).encode('utf-8'))
            else:
                self.send_response(404)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({'error': 'Playlist not found'}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_spotinox_playlist_detail: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_spotinox_create_track(self):
        """Create new Spotinox track"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            audio = data.get('audio')
            title = data.get('title', '').strip()
            artist = data.get('artist', '').strip()
            album = data.get('album', '').strip()
            duration = data.get('duration', 0)
            
            if not audio or not title:
                self.send_error(400, 'Audio and title required')
                return
            
            track_id = str(uuid.uuid4())
            track = {
                'id': track_id,
                'user': username,
                'audio': audio,
                'title': title,
                'artist': artist,
                'album': album,
                'duration': duration,
                'timestamp': time.time(),
                'likes': []
            }
            
            spotinox_file = os.path.join(DATA_DIR, 'spotinox', 'tracks.json')
            tracks = load_json(spotinox_file, [])
            tracks.append(track)
            save_json(spotinox_file, tracks)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'track': track}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_spotinox_create_track: {e}")
            self.send_error(500, str(e))
    
    def handle_spotinox_like(self):
        """Like/unlike a track"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            track_id = data.get('trackId')
            
            if not track_id:
                self.send_error(400, 'Track ID required')
                return
            
            spotinox_file = os.path.join(DATA_DIR, 'spotinox', 'tracks.json')
            tracks = load_json(spotinox_file, [])
            track = next((t for t in tracks if t.get('id') == track_id), None)
            
            if not track:
                self.send_error(404, 'Track not found')
                return
            
            if 'likes' not in track:
                track['likes'] = []
            
            if username in track['likes']:
                track['likes'].remove(username)
                liked = False
            else:
                track['likes'].append(username)
                liked = True
            
            save_json(spotinox_file, tracks)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'liked': liked, 'likes': len(track['likes'])}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_spotinox_like: {e}")
            self.send_error(500, str(e))
    
    def handle_spotinox_create_playlist(self):
        """Create new playlist"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            name = data.get('name', '').strip()
            description = data.get('description', '').strip()
            
            if not name:
                self.send_error(400, 'Playlist name required')
                return
            
            playlist_id = str(uuid.uuid4())
            playlist = {
                'id': playlist_id,
                'user': username,
                'name': name,
                'description': description,
                'tracks': [],
                'timestamp': time.time(),
                'public': True
            }
            
            playlists_file = os.path.join(DATA_DIR, 'spotinox', 'playlists.json')
            playlists = load_json(playlists_file, [])
            playlists.append(playlist)
            save_json(playlists_file, playlists)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'playlist': playlist}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_spotinox_create_playlist: {e}")
            self.send_error(500, str(e))
    
    def handle_spotinox_add_to_playlist(self, playlist_id):
        """Add track to playlist"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            track_id = data.get('trackId')
            
            if not track_id:
                self.send_error(400, 'Track ID required')
                return
            
            playlists_file = os.path.join(DATA_DIR, 'spotinox', 'playlists.json')
            playlists = load_json(playlists_file, [])
            playlist = next((p for p in playlists if p.get('id') == playlist_id), None)
            
            if not playlist:
                self.send_error(404, 'Playlist not found')
                return
            
            if playlist['user'] != username:
                self.send_error(403, 'Not authorized')
                return
            
            if 'tracks' not in playlist:
                playlist['tracks'] = []
            
            if track_id in playlist['tracks']:
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({'success': False, 'error': 'Track already in playlist'}).encode('utf-8'))
                return
            
            playlist['tracks'].append(track_id)
            save_json(playlists_file, playlists)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_spotinox_add_to_playlist: {e}")
            self.send_error(500, str(e))
    
    def handle_spotinox_remove_from_playlist(self, playlist_id):
        """Remove track from playlist"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            track_id = data.get('trackId')
            
            if not track_id:
                self.send_error(400, 'Track ID required')
                return
            
            playlists_file = os.path.join(DATA_DIR, 'spotinox', 'playlists.json')
            playlists = load_json(playlists_file, [])
            playlist = next((p for p in playlists if p.get('id') == playlist_id), None)
            
            if not playlist:
                self.send_error(404, 'Playlist not found')
                return
            
            if playlist['user'] != username:
                self.send_error(403, 'Not authorized')
                return
            
            if 'tracks' not in playlist or track_id not in playlist['tracks']:
                self.send_error(404, 'Track not in playlist')
                return
            
            playlist['tracks'].remove(track_id)
            save_json(playlists_file, playlists)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_spotinox_remove_from_playlist: {e}")
            self.send_error(500, str(e))

    # ---------- TWEETOX HANDLERS ----------
    def handle_tweetox_tweets(self):
        """Get all Tweetox tweets"""
        try:
            tweetox_file = os.path.join(DATA_DIR, 'tweetox', 'tweets.json')
            tweets = load_json(tweetox_file, [])
            tweets.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'tweets': tweets}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_tweetox_tweets: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_tweetox_user_tweets(self, username):
        """Get tweets by specific user"""
        try:
            tweetox_file = os.path.join(DATA_DIR, 'tweetox', 'tweets.json')
            all_tweets = load_json(tweetox_file, [])
            user_tweets = [t for t in all_tweets if t.get('user') == username]
            user_tweets.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'tweets': user_tweets}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_tweetox_user_tweets: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_tweetox_tweet_detail(self, tweet_id):
        """Get single tweet detail"""
        try:
            tweetox_file = os.path.join(DATA_DIR, 'tweetox', 'tweets.json')
            tweets = load_json(tweetox_file, [])
            tweet = next((t for t in tweets if t.get('id') == tweet_id), None)
            
            if tweet:
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Cache-Control', 'no-cache')
                self.end_headers()
                self.wfile.write(json.dumps({'tweet': tweet}).encode('utf-8'))
            else:
                self.send_response(404)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({'error': 'Tweet not found'}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_tweetox_tweet_detail: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_tweetox_create_tweet(self):
        """Create new Tweetox tweet"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            text = data.get('text', '').strip()
            
            if not text:
                self.send_error(400, 'Text required')
                return
            
            if len(text) > 280:
                self.send_error(400, 'Text too long (max 280 characters)')
                return
            
            tweet_id = str(uuid.uuid4())
            tweet = {
                'id': tweet_id,
                'user': username,
                'text': text,
                'timestamp': time.time(),
                'likes': [],
                'comments': []
            }
            
            tweetox_file = os.path.join(DATA_DIR, 'tweetox', 'tweets.json')
            tweets = load_json(tweetox_file, [])
            tweets.append(tweet)
            save_json(tweetox_file, tweets)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'tweet': tweet}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_tweetox_create_tweet: {e}")
            self.send_error(500, str(e))
    
    def handle_tweetox_like(self):
        """Like/unlike a tweet"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            tweet_id = data.get('tweetId')
            
            if not tweet_id:
                self.send_error(400, 'Tweet ID required')
                return
            
            tweetox_file = os.path.join(DATA_DIR, 'tweetox', 'tweets.json')
            tweets = load_json(tweetox_file, [])
            tweet = next((t for t in tweets if t.get('id') == tweet_id), None)
            
            if not tweet:
                self.send_error(404, 'Tweet not found')
                return
            
            if 'likes' not in tweet:
                tweet['likes'] = []
            
            if username in tweet['likes']:
                tweet['likes'].remove(username)
                liked = False
            else:
                tweet['likes'].append(username)
                liked = True
            
            save_json(tweetox_file, tweets)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'liked': liked, 'likes': len(tweet['likes'])}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_tweetox_like: {e}")
            self.send_error(500, str(e))
    
    def handle_tweetox_comment(self):
        """Add comment to tweet"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            tweet_id = data.get('tweetId')
            comment_text = data.get('comment', '').strip()
            
            if not tweet_id or not comment_text:
                self.send_error(400, 'Tweet ID and comment required')
                return
            
            tweetox_file = os.path.join(DATA_DIR, 'tweetox', 'tweets.json')
            tweets = load_json(tweetox_file, [])
            tweet = next((t for t in tweets if t.get('id') == tweet_id), None)
            
            if not tweet:
                self.send_error(404, 'Tweet not found')
                return
            
            if 'comments' not in tweet:
                tweet['comments'] = []
            
            comment = {
                'id': str(uuid.uuid4()),
                'user': username,
                'text': comment_text,
                'timestamp': time.time()
            }
            
            tweet['comments'].append(comment)
            save_json(tweetox_file, tweets)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'comment': comment}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_tweetox_comment: {e}")
            self.send_error(500, str(e))


    # ---------- IDEAOX HANDLERS ----------
    def handle_ideaox_ideas(self):
        """Get all Ideaox ideas"""
        try:
            ideaox_file = os.path.join(DATA_DIR, 'ideaox', 'ideas.json')
            ideas = load_json(ideaox_file, [])
            ideas.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'ideas': ideas}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_ideaox_ideas: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_ideaox_user_ideas(self, username):
        """Get ideas by specific user"""
        try:
            ideaox_file = os.path.join(DATA_DIR, 'ideaox', 'ideas.json')
            all_ideas = load_json(ideaox_file, [])
            user_ideas = [i for i in all_ideas if i.get('user') == username]
            user_ideas.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'ideas': user_ideas}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_ideaox_user_ideas: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_ideaox_idea_detail(self, idea_id):
        """Get single idea detail"""
        try:
            ideaox_file = os.path.join(DATA_DIR, 'ideaox', 'ideas.json')
            ideas = load_json(ideaox_file, [])
            idea = next((i for i in ideas if i.get('id') == idea_id), None)
            
            if idea:
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Cache-Control', 'no-cache')
                self.end_headers()
                self.wfile.write(json.dumps({'idea': idea}).encode('utf-8'))
            else:
                self.send_response(404)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({'error': 'Idea not found'}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_ideaox_idea_detail: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_ideaox_create_idea(self):
        """Create new Ideaox idea"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            title = data.get('title', '').strip()
            description = data.get('description', '').strip()
            category = data.get('category', 'other')
            
            if not title or not description:
                self.send_error(400, 'Title and description required')
                return
            
            idea_id = str(uuid.uuid4())
            idea = {
                'id': idea_id,
                'user': username,
                'title': title,
                'description': description,
                'category': category,
                'timestamp': time.time(),
                'votes': []
            }
            
            ideaox_file = os.path.join(DATA_DIR, 'ideaox', 'ideas.json')
            ideas = load_json(ideaox_file, [])
            ideas.append(idea)
            save_json(ideaox_file, ideas)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'idea': idea}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_ideaox_create_idea: {e}")
            self.send_error(500, str(e))
    
    def handle_ideaox_vote(self):
        """Vote/unvote an idea"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            idea_id = data.get('ideaId')
            
            if not idea_id:
                self.send_error(400, 'Idea ID required')
                return
            
            ideaox_file = os.path.join(DATA_DIR, 'ideaox', 'ideas.json')
            ideas = load_json(ideaox_file, [])
            idea = next((i for i in ideas if i.get('id') == idea_id), None)
            
            if not idea:
                self.send_error(404, 'Idea not found')
                return
            
            if 'votes' not in idea:
                idea['votes'] = []
            
            if username in idea['votes']:
                idea['votes'].remove(username)
                voted = False
            else:
                idea['votes'].append(username)
                voted = True
            
            save_json(ideaox_file, ideas)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'voted': voted, 'votes': len(idea['votes'])}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_ideaox_vote: {e}")
            self.send_error(500, str(e))


    # ---------- QUOTOX HANDLERS ----------
    def handle_quotox_quotes(self):
        """Get all Quotox quotes"""
        try:
            quotox_file = os.path.join(DATA_DIR, 'quotox', 'quotes.json')
            quotes = load_json(quotox_file, [])
            quotes.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'quotes': quotes}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_quotox_quotes: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_quotox_user_quotes(self, username):
        """Get quotes by specific user"""
        try:
            quotox_file = os.path.join(DATA_DIR, 'quotox', 'quotes.json')
            all_quotes = load_json(quotox_file, [])
            user_quotes = [q for q in all_quotes if q.get('user') == username]
            user_quotes.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-cache')
            self.end_headers()
            self.wfile.write(json.dumps({'quotes': user_quotes}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_quotox_user_quotes: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_quotox_quote_detail(self, quote_id):
        """Get single quote detail"""
        try:
            quotox_file = os.path.join(DATA_DIR, 'quotox', 'quotes.json')
            quotes = load_json(quotox_file, [])
            quote = next((q for q in quotes if q.get('id') == quote_id), None)
            
            if quote:
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Cache-Control', 'no-cache')
                self.end_headers()
                self.wfile.write(json.dumps({'quote': quote}).encode('utf-8'))
            else:
                self.send_response(404)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({'error': 'Quote not found'}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_quotox_quote_detail: {e}")
            self.send_response(500)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'error': str(e)}).encode('utf-8'))
    
    def handle_quotox_create_quote(self):
        """Create new Quotox quote"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            
            text = data.get('text', '').strip()
            author = data.get('author', '').strip()
            category = data.get('category', 'other')
            
            if not text:
                self.send_error(400, 'Text required')
                return
            
            quote_id = str(uuid.uuid4())
            quote = {
                'id': quote_id,
                'user': username,
                'text': text,
                'author': author,
                'category': category,
                'timestamp': time.time(),
                'likes': []
            }
            
            quotox_file = os.path.join(DATA_DIR, 'quotox', 'quotes.json')
            quotes = load_json(quotox_file, [])
            quotes.append(quote)
            save_json(quotox_file, quotes)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'quote': quote}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_quotox_create_quote: {e}")
            self.send_error(500, str(e))
    
    def handle_quotox_like(self):
        """Like/unlike a quote"""
        try:
            username = get_username_from_cookie(self)
            if not username:
                self.send_error(401, 'Not authenticated')
                return
            
            length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(length).decode('utf-8')
            data = json.loads(body)
            quote_id = data.get('quoteId')
            
            if not quote_id:
                self.send_error(400, 'Quote ID required')
                return
            
            quotox_file = os.path.join(DATA_DIR, 'quotox', 'quotes.json')
            quotes = load_json(quotox_file, [])
            quote = next((q for q in quotes if q.get('id') == quote_id), None)
            
            if not quote:
                self.send_error(404, 'Quote not found')
                return
            
            if 'likes' not in quote:
                quote['likes'] = []
            
            if username in quote['likes']:
                quote['likes'].remove(username)
                liked = False
            else:
                quote['likes'].append(username)
                liked = True
            
            save_json(quotox_file, quotes)
            
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(json.dumps({'success': True, 'liked': liked, 'likes': len(quote['likes'])}).encode('utf-8'))
        except Exception as e:
            print(f"Error in handle_quotox_like: {e}")
            self.send_error(500, str(e))

    # ---------- STATIC FILES ----------
    def _resolve_fun_path(self, rel):
        """Map /fun/... and /neal/... URLs to files under FUN_DIR."""
        parts = [p for p in unquote(rel).split('/') if p]
        if '..' in parts:
            return os.path.join(STATIC_DIR, '__missing_file__')

        if not parts:
            return os.path.join(FUN_DIR, 'index.html')

        if parts[0].lower() == 'neal':
            parts[0] = 'Neal'
        elif parts[0].lower() == 'board':
            parts[0] = 'Board'
            board_dist = os.path.join(FUN_DIR, 'Board', 'client', 'dist')
            if len(parts) == 1:
                index = os.path.join(board_dist, 'index.html')
                if os.path.isfile(index):
                    return index
            rest = os.path.join(*parts[1:]) if len(parts) > 1 else ''
            if rest:
                candidate = os.path.join(board_dist, rest)
                if os.path.isfile(candidate):
                    return candidate
            # SPA fallback for client-side /board/:roomId routes
            index = os.path.join(board_dist, 'index.html')
            if os.path.isfile(index):
                return index
            return os.path.join(STATIC_DIR, '__missing_file__')

        full = os.path.join(FUN_DIR, *parts)
        if os.path.isdir(full):
            index = os.path.join(full, 'index.html')
            if os.path.isfile(index):
                return index
        return full

    def translate_path(self, path):
        if path in ('/', '/home'):
            return os.path.join(LANDING_DIR, 'index.html')
        if path in ('/fun', '/fun/'):
            return os.path.join(FUN_DIR, 'index.html')
        if path.startswith('/fun/'):
            return self._resolve_fun_path(path[len('/fun/'):])
        if path in ('/neal', '/neal/'):
            return os.path.join(FUN_DIR, 'Neal', 'index.html')
        if path.startswith('/neal/'):
            return self._resolve_fun_path('Neal/' + path[len('/neal/'):])
        if path.startswith('/files/'):
            rel = path[len('/files/'):]
            resolved = resolve_file_path(rel)
            if not resolved or not os.path.isfile(resolved):
                return os.path.join(STATIC_DIR, '__missing_file__')
            return resolved
        if path.startswith('/icons/'):
            rel = unquote(path[len('/icons/'):]).lstrip('/')
            if '..' in rel.split('/'):
                return os.path.join(STATIC_DIR, '__missing_file__')
            return os.path.join(DATA_DIR, 'icons', rel)
        if path.startswith('/landing/'):
            rel = unquote(path[len('/landing/'):]).lstrip('/')
            if '..' in rel.split('/'):
                return os.path.join(STATIC_DIR, '__missing_file__')
            return os.path.join(LANDING_DIR, rel)
        return os.path.join(STATIC_DIR, path.lstrip('/'))

# ---------- MAIN ----------
def run():
    try:
        # Create necessary directories
        directories = [
            DATA_DIR,
            os.path.join(DATA_DIR, 'messages'),
            os.path.join(DATA_DIR, 'profiles'),
            os.path.join(DATA_DIR, 'private'),
            os.path.join(DATA_DIR, 'groups'),
            os.path.join(DATA_DIR, 'files'),
            os.path.join(DATA_DIR, 'pinox'),
            os.path.join(DATA_DIR, 'vidinox'),
            os.path.join(DATA_DIR, 'Animox'),
            os.path.join(DATA_DIR, 'spotinox'),
            os.path.join(DATA_DIR, 'tweetox')
        ]
        for directory in directories:
            try:
                os.makedirs(directory, exist_ok=True)
            except Exception as e:
                print(f"Warning: Could not create directory {directory}: {e}")
        start_board_server()
        # Start server
        server = ThreadingHTTPServer((HOST, PORT), ChatHandler)
        print(f'Serving on http://{HOST}:{PORT} Made By Heart For ROSE')
        print('Press Ctrl+C to stop the server')
        
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            print('\nShutting down gracefully...')
            server.shutdown()
            stop_board_server()
            print('Server stopped.')
        except Exception as e:
            print(f'Server error: {e}')
            import traceback
            traceback.print_exc()
            server.shutdown()
            stop_board_server()
            
    except Exception as e:
        print(f'Fatal error starting server: {e}')
        import traceback
        traceback.print_exc()

if __name__ == '__main__':
    run()