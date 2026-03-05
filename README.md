# 🌹 Parinox Chat System

<div align="center">

![Version](https://img.shields.io/badge/version-1.0.0-crimson)
![Python](https://img.shields.io/badge/python-3.8+-blue)
![License](https://img.shields.io/badge/license-MIT-green)
![SSE](https://img.shields.io/badge/real--time-SSE-orange)

**A modern, real-time chat platform with multimedia sharing capabilities**

[Features](#-features) • [Demo](#-demo) • [Installation](#-quick-start) • [Documentation](#-documentation) • [Contributing](#-contributing)

</div>

---

## 📖 About

Parinox is a feature-rich, real-time chat system built with Python and vanilla JavaScript. It leverages **Server-Sent Events (SSE)** for instant message delivery without the complexity of WebSockets. Perfect for teams, communities, or anyone looking for a self-hosted chat solution. The Reason behind this Project is Because of the Limitation in Countries internet and CensorShip where They even blocked SMS, i have created this Website with Basic Python Lib to make Sure we Communicate with friends and Especially to Know about One Person... .

### Why Parinox?

- 🚀 **Zero Dependencies** - Pure Python standard library, no external packages
- ⚡ **Real-Time** - SSE-based instant messaging
- 🎨 **Modern UI** - Clean, responsive design with dark/light themes
- 🔒 **Privacy First** - Self-hosted, your data stays yours
- 🎵 **Multimedia** - Share images, videos, music, and files
- 📱 **Mobile Ready** - PWA support for mobile devices
- 🌐 **Multi-Language** - RTL support (Persian/Arabic)

---

## ✨ Features

### 💬 Messaging
- **Global Chat** - Public chat room for all users
- **Group Chats** - Create and manage private groups
- **Private Messages** - Secure 1-on-1 conversations
- **Anonymous Messages** - Send messages without revealing identity
- **Message Editing** - Edit sent messages
- **Message Reactions** - React with emojis
- **Reply Threading** - Reply to specific messages
- **Voice Messages** - Record and send audio

### 📸 Pinox (Image Gallery)
- Share photos with captions
- Like and comment on posts
- User-specific galleries
- Full-screen image viewer

### 🎵 Spotinox (Music Streaming)
- Upload and stream music tracks
- Create and manage playlists
- Like favorite tracks
- Album and artist metadata
- Built-in audio player

### 🎬 Vidinox (Video Sharing)
- Upload and share videos
- Video player with controls
- View counter
- Like and comment system

### 👤 User Features
- **Custom Profiles** - Avatar, bio, display name
- **User Colors** - Unique color per user
- **Online Status** - See who's online
- **Privacy Settings** - Hide online status
- **Password Protection** - Optional per-user passwords

### 📞 Voice Calls
- WebRTC-based voice calls
- Group voice chat
- Minimize call window
- Active call indicators

### 🎨 Customization
- **Themes** - Dark and light modes
- **Custom Colors** - Per-user message colors
- **Display Names** - Customize how you appear
- **Avatars** - Profile pictures

### 🔔 Notifications
- Browser notifications
- Sound alerts
- Announcement system
- Dismissible announcements

---

## 🎯 Demo

### Screenshots

```
┌─────────────────────────────────────────────────────────┐
│  🌹 PARINOX                                 🌙 ⚙️ 👤  │
├─────────────────────────────────────────────────────────┤
│                                                         │
│  Alice: Hey everyone! 👋                               │
│  Bob: Welcome to Parinox!                               │
│  Charlie: Check out this photo! 📸                     │
│                                                         │
│  [Image Preview]                                        │
│                                                         │
│  You: This is amazing! 🎉                              │
│                                                         │
├─────────────────────────────────────────────────────────┤
│  Type a message...                            📎 🎤 ➤ │
└─────────────────────────────────────────────────────────┘
```

### Live Demo

*Sorry They Blocked all domains to outside of Iran...*

---

## 🚀 Quick Start

### Prerequisites

- Python 3.8 or higher
- SSL certificates (for HTTPS)

### Installation

```bash
# Clone the repository
git clone https://github.com/DanixMP/SSE-Based-Web-Chat.git
cd SSE-Based-Web-Chat

# Configure server settings
nano server.py  # Update HOST, PORT, PUBLIC_HOST

# Generate SSL certificates (development)
openssl req -x509 -newkey rsa:4096 -nodes \
  -keyout key.pem -out cert.pem -days 365 \
  -subj "/CN=localhost"

# Run the server
python3 server.py
```

### Access the Application

Open your browser and navigate to:
```
https://localhost:1127
```

**Default Login:**
- Username: Any name from `users.json`
- Password: Leave empty (unless configured)

---

## 📁 Project Structure

```
SSE-Based-Web-Chat/
├── 📄 server.py                   # Main server application
├── 🔐 cert.pem, key.pem           # SSL certificates
├── 👥 users.json                  # User list
│
├── 📂 static/                     # Frontend assets
│   ├── index.html                 # Login page
│   ├── css/                       # Stylesheets
│   ├── js/                        # JavaScript files
│   ├── html/                      # Application pages
│   ├── fonts/                     # Font files
│   ├── images/                    # Images & icons
│   └── bootstrap/                 # Bootstrap library
│
├── 📂 data/                       # Data storage
│   ├── messages/                  # Global chat messages
│   ├── groups/                    # Group chat messages
│   ├── private/                   # Private conversations
│   ├── pinox/                     # Image posts
│   ├── spotinox/                  # Music tracks & playlists
│   ├── vidinox/                   # Video posts
│   ├── profiles/                  # User profiles
│   └── conversation_map.json     # Private chat mapping
│
└── 📂 documentation/               # Documentation
    ├── 01_SSE_MESSAGING_ARCHITECTURE.md
    ├── 02_BACKEND_API_REFERENCE.md
    └── 03_DEPLOYMENT_GUIDE.md
```

---

## 📚 Documentation

Comprehensive documentation is available in the `/documentation` folder:

### 📡 [SSE Messaging Architecture](documentation/01_SSE_MESSAGING_ARCHITECTURE.md)
Learn how the real-time messaging system works:
- SSE connection management
- Message storage and retrieval
- Broadcasting mechanism
- Client-side rendering
- Performance optimizations

### 🔧 [Backend API Reference](documentation/02_BACKEND_API_REFERENCE.md)
Complete API documentation:
- Authentication endpoints
- Messaging API
- File upload
- User management
- Pinox, Spotinox, Vidinox APIs
- Error handling

### 🚀 [Deployment Guide](documentation/03_DEPLOYMENT_GUIDE.md)
Production deployment instructions:
- SSL/TLS setup
- systemd service configuration
- Docker deployment
- Cloud deployment (AWS, DigitalOcean)
- Nginx reverse proxy
- Security hardening
- Monitoring and logging

---

## 🛠️ Technology Stack

### Backend
- **Python 3.8+** - Core server
- **http.server** - HTTP server (built-in)
- **threading** - Concurrent connections
- **json** - Data storage
- **SSL/TLS** - Secure connections

### Frontend
- **Vanilla JavaScript** - No frameworks
- **Bootstrap 5** - UI components
- **CSS3** - Custom styling
- **EventSource API** - SSE client
- **WebRTC** - Voice calls

### Architecture
- **SSE (Server-Sent Events)** - Real-time updates
- **REST API** - HTTP endpoints
- **File-based Storage** - JSON files
- **Session-based Auth** - Cookie authentication

---

## 🔒 Security Features

- ✅ **HTTPS/TLS** - Encrypted connections
- ✅ **Session Management** - Secure cookie-based sessions
- ✅ **Password Protection** - Optional user passwords
- ✅ **File Validation** - MIME type checking
- ✅ **Privacy Controls** - Hide online status
- ✅ **Anonymous Messaging** - Identity protection

### Security Recommendations

For production deployment:
- Use strong SSL certificates (Let's Encrypt)
- Implement rate limiting
- Add bcrypt for password hashing
- Use a reverse proxy (Nginx)
- Enable firewall rules
- Regular security updates

---

## 🎨 Customization

### Themes

Switch between dark and light modes:
```javascript
// In browser console or settings
localStorage.setItem('theme', 'dark');  // or 'light'
```

### User Colors

Edit `static/user_colors.json`:
```json
{
  "alice": "#ff5733",
  "bob": "#33ff57",
  "charlie": "#3357ff"
}
```

### Display Names

Edit `static/user_names.json`:
```json
{
  "alice": "Alice Wonder",
  "bob": "Bob Builder",
  "charlie": "Charlie Brown"
}
```

---

## 🔧 Configuration

### Server Settings

Edit `server.py`:

```python
# Server configuration
HOST = 'localhost'              # Bind address
PORT = 1127                     # Server port

# Public URL
PUBLIC_HOST = 'yourdomain.com'  # Your domain or IP
PUBLIC_PORT = 1127
PUBLIC_PROTOCOL = 'https'

# Session timeout
SESSION_TIMEOUT = 60 * 60 * 24  # 1 day (in seconds)
```

### File Paths

```python
STATIC_DIR = 'static'           # Frontend files
DATA_DIR = 'data'               # Data storage
USERS_FILE = 'static/users.json'
GROUPS_FILE = 'static/groups.json'
```

---

## 📊 Performance

### Benchmarks

- **Concurrent Users:** 100+ simultaneous connections
- **Message Latency:** <50ms (local network)
- **File Upload:** Up to 100MB per file
- **Memory Usage:** ~50MB base + ~1MB per active user

### Optimization Tips

1. **Use Nginx** as reverse proxy
2. **Enable compression** for static files
3. **Migrate to PostgreSQL** for high traffic
4. **Use Redis** for session storage
5. **CDN** for static assets

---

## 🐛 Troubleshooting

### Common Issues

**Port already in use:**
```bash
sudo lsof -i :1127
sudo kill -9 <PID>
```

**SSL certificate errors:**
```bash
# Regenerate certificates
openssl req -x509 -newkey rsa:4096 -nodes \
  -keyout key.pem -out cert.pem -days 365
```

**Permission denied:**
```bash
sudo chown -R $USER:$USER .
chmod +x server.py
```

**SSE not connecting:**
- Check firewall allows port 1127
- Verify SSL certificates are valid
- Check browser console for errors

---

## 🤝 Contributing

Contributions are welcome! Here's how you can help:

### Ways to Contribute

- 🐛 Report bugs
- 💡 Suggest new features
- 📝 Improve documentation
- 🔧 Submit pull requests
- ⭐ Star the repository

### Development Setup

```bash
# Fork and clone
git clone https://github.com/YOUR_USERNAME/SSE-Based-Web-Chat.git
cd SSE-Based-Web-Chat

# Create a branch
git checkout -b feature/amazing-feature

# Make changes and test
python3 server.py

# Commit and push
git add .
git commit -m "Add amazing feature"
git push origin feature/amazing-feature

# Open a Pull Request
```

### Code Style

- Follow PEP 8 for Python code
- Use meaningful variable names
- Add comments for complex logic
- Test before submitting

---

## 📜 License

This project is licensed under the **MIT License** - see the [LICENSE](LICENSE) file for details.

```
MIT License

Copyright (c) 2026 DanixMP

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.
```

---

## 🙏 Acknowledgments

- **Bootstrap** - UI framework
- **Python Community** - Amazing standard library
- **Contributors** - Everyone who helped improve this project

### 💝 Special Thanks

This project wouldn't be possible without the amazing team members who tested, provided feedback, and inspired features:

- **M.** - Mahdi - _"[The Man Behind All of the Code and Anything]"_
- **S** - Selina - _"[The Reason Behind the Existance of Such Project :) 🤍]"_
- **Soheilll** - Soheil - _"[The Man always standed with us, also ANNOYED ME SOMETIMES.]"_
- **ZED** - Zahra - _"[The Real Hero of the Website]"_
- **Zynb** - Zeynab - _"[The Sherlock of the Team, AT SCARY LEVEL]"_
- **Tina** - Tina - _"[Seems like silent but NOT AT ALL.]"_
- **Lilith** - Ela - _"[Always can Count on her]"_
- **Hosein** - Hosein - _"[Always One of the Best supporters of the Website]"_

> Each person brought unique perspectives and helped shape Parinox into what it is today. There was Sevtal other Persons used the Website also Thank you!🌹

---

## 📞 Support

### Get Help

- 📖 [Documentation](documentation/)
- 🐛 [Issue Tracker](https://github.com/DanixMP/SSE-Based-Web-Chat/issues)
- 💬 [Discussions](https://github.com/DanixMP/SSE-Based-Web-Chat/discussions)

### Contact

- **GitHub:** [@DanixMP](https://github.com/DanixMP)
- **Repository:** [SSE-Based-Web-Chat](https://github.com/DanixMP/SSE-Based-Web-Chat)

---

## 🗺️ Roadmap

### Upcoming Features I Wish...

- [ ] Mobile apps (iOS/Android)
- [ ] End-to-end encryption
- [ ] Video calls
- [ ] Screen sharing
- [ ] Message search
- [ ] File preview
- [ ] Markdown support
- [ ] Code syntax highlighting
- [ ] Emoji picker
- [ ] GIF support
- [ ] Stickers
- [ ] Polls
- [ ] Scheduled messages
- [ ] Message pinning
- [ ] User roles & permissions
- [ ] Admin dashboard
- [ ] Analytics
- [ ] API webhooks
- [ ] Third-party integrations

---

## 📈 Stats

<div align="center">

![GitHub stars](https://img.shields.io/github/stars/DanixMP/SSE-Based-Web-Chat?style=social)
![GitHub forks](https://img.shields.io/github/forks/DanixMP/SSE-Based-Web-Chat?style=social)
![GitHub watchers](https://img.shields.io/github/watchers/DanixMP/SSE-Based-Web-Chat?style=social)

</div>

---

## 🌟 Star History

If you find this project useful, please consider giving it a star! ⭐

---

<div align="center">

**Made with ❤️ by [DanixMP](https://github.com/DanixMP)**

[⬆ Back to Top](#-parinox-chat-system)

</div>
