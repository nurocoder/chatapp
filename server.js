/**
 * WebSocket Server (Node.js) - History (Tarixçə) ilə
 * Mesajlar serverdə yadda saxlanılır və qoşulduqda göndərilir.
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

// --- YENİLİMƏ: Server Yaddaşı ---
const messageHistory = []; // Bütün mesajlar burada saxlanılacaq

const wss = new WebSocket.Server({ noServer: true });
const clients = new Set();

const server = http.createServer((req, res) => {
    // Səhifələri təqdim et
    if ((req.url === '/' || req.url === '/admin') && !req.headers.upgrade) {
        const filePath = path.join(__dirname, 'index.html');
        fs.readFile(filePath, (err, data) => {
            if (err) { res.writeHead(404); res.end('Fayl tapılmadı'); return; }
            res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }); 
            res.end(data);
        });
        return;
    }

    // WebSocket Bağlantısı
    if (req.url.startsWith('/ws') && req.headers.upgrade &&
        req.headers.upgrade.toLowerCase() === 'websocket' &&
        req.headers.connection.match(/\bupgrade\b/i)) {
        
        // --- YENİLİMƏ: URL-dən rolunu (Admin və ya Müştəri) oxuyuruq ---
        // Məsələn: ws://localhost:8080/ws?role=admin
        const urlParts = req.url.split('?');
        const params = new URLSearchParams(urlParts[1]);
        const userRole = params.get('role') || 'customer'; 

        // Rolu ws obyektinə yazırıq
        wss.handleUpgrade(req, req.socket, Buffer.alloc(0), (ws) => {
            ws.role = userRole; 
            onSocketConnect(ws);
        });
        return;
    }

    res.writeHead(404); 
    res.end('Səhifə tapılmadı');
});

function onSocketConnect(ws) {
    clients.add(ws);
    console.log(`Yeni bağlantı: ${ws.role}. Ümumi: ${clients.size}`);

    // --- YENİLİMƏ: Qoşulan istifadəçiyə Keçmiş Mesajları (History) Göndər ---
    // Mesajları göndərməzdən əvvəl 'sender' (mən/o) məntiqini düzgün qururuq
    // Əgər mesajı bu istifadəçi yazıbsa -> 'me', deyilsə -> 'them'
    const historyForUser = messageHistory.map(msg => ({
        ...msg,
        sender: (msg.role === ws.role) ? 'me' : 'them'
    }));

    if (historyForUser.length > 0) {
        ws.send(JSON.stringify({ type: 'history', messages: historyForUser }));
    }

    ws.on('message', (message) => {
        try {
            const data = JSON.parse(message);

                                 // 1. HAL: Oxunma Bildirişi (Read Receipt)
            // Əgər mesaj növü 'read'-dırsa (müştəri mesajı oxuyub)
            if (data.type === 'read') {
                
                // --- MÜHİM DÜZƏLİŞ: Server yaddaşındakı statusu 'read' edirik ---
                const msgIndex = messageHistory.findIndex(m => m.id === data.id);
                if (msgIndex !== -1) {
                    messageHistory[msgIndex].status = 'read'; 
                }
                // -------------------------------------------------------------

                // Göndərənə (ws) uyğun olmayan digər istifadəçiyə göndər
                const readPayload = JSON.stringify({ type: 'read_receipt', id: data.id, sender: 'them' });
                for (let client of clients) {
                    if (client.readyState === WebSocket.OPEN && client !== ws) {
                        client.send(readPayload);
                    }
                }
                return; // Əməliyyatı bitir
            }

            // 2. Tarixçəni təmizləmə
            if (data.type === 'clear_history') {
                messageHistory.length = 0; // Server yaddaşını təmizlə
                for (let client of clients) {
                    if (client.readyState === WebSocket.OPEN) {
                        client.send(JSON.stringify({ type: 'clear_history' }));
                    }
                }
                return;
            }

            // 3. Fayl ölçüsü yoxlanışı
            if ((data.type === 'file' || data.type === 'audio') && data.data) {
                const maxSizeInBytes = 5 * 1024 * 1024;
                if (data.data.length > maxSizeInBytes * 1.37) { 
                    ws.send(JSON.stringify({ type: 'system', text: "Fayl çox böyük! Max 5 MB." }));
                    return;
                }
            }

            // 4. Mesaj Göndərmə və Saxlama
            const timestamp = data.timestamp || Date.now();
            const messageId = data.tempId || (timestamp + Math.random().toString(36).substr(2, 9));
            const isRecipientOnline = clients.size > 1;
            const deliveryStatus = isRecipientOnline ? 'delivered' : 'sent';
            let senderName = data.senderName || "İstifadəçi";

            // --- YENİLİMƏ: Mesajı Server Yaddaşına Yaz ---
            const messageRecord = {
                id: messageId,
                type: data.type,
                text: data.text,
                data: data.data,
                timestamp: timestamp,
                senderName: senderName,
                role: ws.role // Hək göndərib? (Admin yoxsa Customer)
            };

            messageHistory.push(messageRecord);
            
            // Yaddaş çox dolmasın deyə son 50 mesajı saxlayırıq
            if (messageHistory.length > 50) {
                messageHistory.shift();
            }

            // Hamıya yayımla (Broadcast)
            for (let client of clients) {
                if (client.readyState === WebSocket.OPEN) {
                    const isMe = (client === ws);
                    // Status: Göndərən üçün 'sent/delivered', Qarşı tərəf üçün 'read'
                    const status = isMe ? deliveryStatus : 'read';
                    
                    let payload = {
                        id: messageRecord.id,
                        type: messageRecord.type,
                        sender: (messageRecord.role === client.role) ? 'me' : 'them',
                        timestamp: messageRecord.timestamp,
                        status: status,
                        senderName: messageRecord.senderName
                    };

                    if (data.type === 'file' || data.type === 'audio') {
                        payload.data = messageRecord.data;
                    } else {
                        payload.text = messageRecord.text;
                    }

                    try { 
                        client.send(JSON.stringify(payload)); 
                    } catch (err) { 
                        clients.delete(client); 
                        client.close(); 
                    }
                }
            }
        } catch (e) { 
            console.error("Xəta:", e.message); 
        }
    });

    ws.on('close', () => { 
        clients.delete(ws); 
        console.log("Bağlantı kəsildi.");
    });
    
    ws.on('error', (error) => { 
        clients.delete(ws); 
    });
}

server.listen(8080, () => console.log('Server işləyir (History Modu):\n1. Müştəri: http://localhost:8080\n2. Operator: http://localhost:8080/admin'));