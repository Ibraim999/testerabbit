const express = require('express');
const bodyParser = require('body-parser');
const amqp = require('amqplib');
const path = require('path');

const app = express();
const PORT = 3000;
const RABBITMQ_URL = 'amqp://localhost';
const QUEUE_NAME = 'email_queue';


let connection = null;
let channel = null;

async function setupRabbitMQ() {
    try {
        console.log("[PRODUCER] Conectando ao RabbitMQ...");
        connection = await amqp.connect(RABBITMQ_URL);
        channel = await connection.createChannel();
        await channel.assertQueue(QUEUE_NAME, { durable: true });
        console.log("[PRODUCER] Conexão RabbitMQ estabelecida e fila pronta.");
        

        connection.on("error", (err) => {
            console.error("[CRITICAL] Erro de conexão com RabbitMQ. Tentando reconectar...", err.message);
            connection = null;
            channel = null;
            setTimeout(setupRabbitMQ, 5000); 
        });

    } catch (error) {
        console.error(" [FATAL] Não foi possível conectar ao RabbitMQ:", error.message);
        connection = null;
        channel = null;
        setTimeout(setupRabbitMQ, 5000); 
    }
}

setupRabbitMQ();


app.use(bodyParser.urlencoded({ extended: true }));


app.get('/', (req, res) => {
    res.sendFile(path.join(__dirname, 'index.html'));
});


app.post('/send', async (req, res) => {
    const { name, description } = req.body;

    if (!channel) {
    
        console.error(" [!] Falha no envio: Canal RabbitMQ indisponível.");
        return res.status(503).send(`
            <script>
                alert('Erro temporário no servidor. Tente novamente em instantes.');
                window.location.href = '/';
            </script>
        `);
    }

    try {
        const message = {
            senderName: name,
            body: description,
            date: new Date().toISOString()
        };

        
        channel.sendToQueue(
            QUEUE_NAME, 
            Buffer.from(JSON.stringify(message)), 
            { persistent: true }
        );
        
        console.log(`[x] Mensagem enviada para a fila: ${name}`);
        
        
        res.send(`
            <script>
                alert('Mensagem enviada com sucesso para a fila! O e-mail será processado em segundo plano.');
                window.location.href = '/';
            </script>
        `);

    } catch (error) {
        console.error(" [!] Erro ao enviar mensagem pelo canal:", error.message);
        res.status(500).send("Erro interno ao tentar enviar mensagem.");
    }
});

app.listen(PORT, () => {
    console.log(`[PRODUCER] Servidor web rodando em http://localhost:${PORT}`);
});