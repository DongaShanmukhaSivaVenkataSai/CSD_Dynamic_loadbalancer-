// ============================================================
// GLOBAL VARIABLES
// ============================================================

let socket = null;
let currentUser = null;
let reconnectTimer = null;

// ============================================================
// DOM ELEMENTS
// ============================================================

const authPage = document.getElementById("authPage");
const chatPage = document.getElementById("chatPage");

const loginForm = document.getElementById("loginForm");
const loginUsername = document.getElementById("loginUsername");
const loginError = document.getElementById("loginError");
const loginButton = document.getElementById("loginButton");

const logoutButton = document.getElementById("logoutButton");
const messagesContainer = document.getElementById("messagesContainer");
const messageForm = document.getElementById("messageForm");
const messageInput = document.getElementById("messageInput");
const sendButton = document.getElementById("sendButton");
const characterCount = document.getElementById("characterCount");

const usersList = document.getElementById("usersList");
const userCount = document.getElementById("userCount");
const onlineText = document.getElementById("onlineText");
const connectionStatus = document.getElementById("connectionStatus");

const currentUserName = document.getElementById("currentUserName");
const currentUsername = document.getElementById("currentUsername");
const currentUserAvatar = document.getElementById("currentUserAvatar");

const chatError = document.getElementById("chatError");
const chatErrorText = document.getElementById("chatErrorText");
const closeError = document.getElementById("closeError");

// ============================================================
// INITIALIZATION
// ============================================================

document.addEventListener("DOMContentLoaded", function() {
    checkAuthentication();
});

function checkAuthentication() {
    const saved = localStorage.getItem("group_chat_user");
    if (saved) {
        try {
            currentUser = JSON.parse(saved);
            showChatApp();
            return;
        } catch (e) {
            localStorage.removeItem("group_chat_user");
        }
    }
    showAuthPage();
}

function showAuthPage() {
    authPage.classList.remove("hidden");
    chatPage.classList.add("hidden");
    if (socket) {
        socket.close();
        socket = null;
    }
}

function showChatApp() {
    authPage.classList.add("hidden");
    chatPage.classList.remove("hidden");

    currentUserName.textContent = currentUser.display_name;
    currentUsername.textContent = "@" + currentUser.username;
    currentUserAvatar.textContent = currentUser.display_name.charAt(0).toUpperCase();

    connectWebSocket();
}

// ============================================================
// JOIN / LOGIN (NO PASSWORD REQUIRED)
// ============================================================

if (loginForm) {
    loginForm.addEventListener("submit", function(event) {
        event.preventDefault();
        const rawName = loginUsername.value.trim();
        if (!rawName) {
            showLoginError("Please enter a display name or client name.");
            return;
        }

        currentUser = {
            username: rawName,
            display_name: rawName
        };

        localStorage.setItem("group_chat_user", JSON.stringify(currentUser));
        showChatApp();
    });
}

function showLoginError(msg) {
    if (loginError) {
        loginError.textContent = msg;
        loginError.classList.add("show");
        setTimeout(() => loginError.classList.remove("show"), 4000);
    }
}

// ============================================================
// LOGOUT
// ============================================================

if (logoutButton) {
    logoutButton.addEventListener("click", function() {
        localStorage.removeItem("group_chat_user");
        currentUser = null;
        if (socket) {
            socket.close();
            socket = null;
        }
        showAuthPage();
    });
}

// ============================================================
// NATIVE WEBSOCKET CONNECTION
// ============================================================

function connectWebSocket() {
    if (socket && (socket.readyState === WebSocket.OPEN || socket.readyState === WebSocket.CONNECTING)) {
        return;
    }

    clearTimeout(reconnectTimer);

    const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
    const wsUrl = `${protocol}//${window.location.host}/ws`;

    console.log("Connecting to WebSocket:", wsUrl);
    socket = new WebSocket(wsUrl);

    socket.onopen = function() {
        console.log("WebSocket connected successfully");
        if (connectionStatus) {
            connectionStatus.className = "connection-status connected";
            connectionStatus.innerHTML = "<span></span> Connected";
        }
        if (sendButton) sendButton.disabled = false;

        // Announce user join
        if (currentUser) {
            socket.send(JSON.stringify({
                type: "join",
                username: currentUser.username,
                display_name: currentUser.display_name
            }));
        }
    };

    socket.onmessage = function(event) {
        try {
            const data = JSON.parse(event.data);
            handleIncomingEvent(data);
        } catch (e) {
            console.error("Error parsing WebSocket message:", e);
        }
    };

    socket.onerror = function(err) {
        console.error("WebSocket error:", err);
    };

    socket.onclose = function() {
        console.log("WebSocket connection closed. Reconnecting in 2s...");
        if (connectionStatus) {
            connectionStatus.className = "connection-status disconnected";
            connectionStatus.innerHTML = "<span></span> Reconnecting...";
        }
        if (sendButton) sendButton.disabled = true;

        // Auto-reconnect if still on chat page
        if (currentUser) {
            reconnectTimer = setTimeout(connectWebSocket, 2000);
        }
    };
}

// ============================================================
// INCOMING EVENT DISPATCHER
// ============================================================

function handleIncomingEvent(data) {
    const eventType = data.type;

    if (eventType === "chat_history") {
        clearMessages();
        const msgs = data.messages || [];
        msgs.forEach(addUserMessage);
        scrollToBottom();
    } else if (eventType === "new_message") {
        addUserMessage(data);
        scrollToBottom();
    } else if (eventType === "user_list") {
        updateUsers(data.users || []);
    } else if (eventType === "system_message") {
        addSystemMessage(data.message, data.timestamp);
        scrollToBottom();
    } else if (eventType === "error_message") {
        showChatError(data.message);
    }
    // "ack" confirms a sent message was stored; the message itself arrives as "new_message".
}

// Server timestamps are ISO 8601 UTC ("2026-12-11T11:50:27Z"); show them in local time.
function formatTime(timestamp) {
    if (!timestamp) return "";
    const date = new Date(timestamp);
    return isNaN(date.getTime()) ? timestamp : date.toLocaleTimeString();
}

// Unique id per message so a resend after a reconnect is stored only once.
function newMessageId() {
    if (window.crypto && typeof window.crypto.randomUUID === "function") {
        return window.crypto.randomUUID();  // only available on https:// or localhost
    }
    return Date.now().toString(36) + "-" + Math.random().toString(36).slice(2, 12);
}

// ============================================================
// RENDER MESSAGES
// ============================================================

function clearMessages() {
    if (messagesContainer) {
        messagesContainer.innerHTML = "";
    }
}

function addUserMessage(message) {
    if (!message || !messagesContainer) return;

    // Deduplicate in DOM if message ID already exists
    const existingElement = message.id ? document.getElementById("msg-row-" + message.id) : null;
    if (existingElement) return;

    const row = document.createElement("div");
    if (message.id) row.id = "msg-row-" + message.id;

    const isOwn = currentUser && (message.username === currentUser.username || message["client-name"] === currentUser.username);
    row.className = isOwn ? "message-row own" : "message-row";

    if (!isOwn) {
        const avatar = document.createElement("div");
        avatar.className = "message-avatar";
        const dName = message.display_name || message["client-name"] || message.username || "U";
        avatar.textContent = dName.charAt(0).toUpperCase();
        row.appendChild(avatar);
    }

    const content = document.createElement("div");
    content.className = "message-content";

    const meta = document.createElement("div");
    meta.className = "message-meta";

    const name = document.createElement("strong");
    name.textContent = isOwn ? "You" : (message.display_name || message["client-name"] || message.username || "Anonymous");

    const time = document.createElement("span");
    time.textContent = formatTime(message.timestamp);

    meta.appendChild(name);
    meta.appendChild(time);

    // Cryptographic & Integrity Badges
    if (message.is_tampered) {
        const badge = document.createElement("span");
        badge.className = "security-badge error";
        badge.textContent = "⚠️ DB TAMPERED";
        meta.appendChild(badge);
    } else if (message.is_verified) {
        const badge = document.createElement("span");
        badge.className = "security-badge success";
        badge.textContent = "🛡️ Verified";
        meta.appendChild(badge);
    }

    const bubble = document.createElement("div");
    bubble.className = "message-bubble";
    bubble.textContent = message.message || message.msg || "";

    content.appendChild(meta);
    content.appendChild(bubble);
    row.appendChild(content);

    messagesContainer.appendChild(row);
}

function addSystemMessage(text, timestamp) {
    if (!messagesContainer) return;
    const row = document.createElement("div");
    row.className = "system-message";
    const span = document.createElement("span");
    span.textContent = text + (timestamp ? ` (${formatTime(timestamp)})` : "");
    row.appendChild(span);
    messagesContainer.appendChild(row);
}

function scrollToBottom() {
    if (messagesContainer) {
        messagesContainer.scrollTop = messagesContainer.scrollHeight;
    }
}

// ============================================================
// ONLINE USERS LIST
// ============================================================

function updateUsers(users) {
    if (!usersList) return;
    usersList.innerHTML = "";

    if (userCount) userCount.textContent = users.length;
    if (onlineText) onlineText.textContent = `${users.length} Online`;

    users.forEach(function(username) {
        const li = document.createElement("li");
        li.className = "user-item";

        const av = document.createElement("div");
        av.className = "avatar small";
        av.textContent = username.charAt(0).toUpperCase();

        const info = document.createElement("div");
        info.className = "user-item-info";
        const nameSpan = document.createElement("span");
        nameSpan.className = "user-name";
        nameSpan.textContent = username;
        info.appendChild(nameSpan);

        li.appendChild(av);
        li.appendChild(info);
        usersList.appendChild(li);
    });
}

// ============================================================
// SEND MESSAGE FORM HANDLER
// ============================================================

if (messageForm) {
    messageForm.addEventListener("submit", function(e) {
        e.preventDefault();
        const text = messageInput.value.trim();
        if (!text) return;

        if (!socket || socket.readyState !== WebSocket.OPEN) {
            showChatError("Not connected to server via WebSocket.");
            return;
        }

        const msgPayload = {
            type: "send_message",
            "client-name": currentUser.username,
            msg: text,
            "msg-id": newMessageId()
        };

        socket.send(JSON.stringify(msgPayload));

        messageInput.value = "";
        updateCharacterCount();
        messageInput.focus();
    });
}

if (messageInput) {
    messageInput.addEventListener("keydown", function(e) {
        if (e.key === "Enter" && !e.shiftKey) {
            e.preventDefault();
            messageForm.requestSubmit();
        }
    });

    messageInput.addEventListener("input", updateCharacterCount);
}

function updateCharacterCount() {
    if (characterCount && messageInput) {
        characterCount.textContent = `${messageInput.value.length}/500`;
    }
}

function showChatError(text) {
    if (chatError && chatErrorText) {
        chatErrorText.textContent = text;
        chatError.classList.remove("hidden");
        setTimeout(() => chatError.classList.add("hidden"), 5000);
    }
}

if (closeError) {
    closeError.addEventListener("click", () => {
        if (chatError) chatError.classList.add("hidden");
    });
}
