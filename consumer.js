const amqp = require('amqplib');
const nodemailer = require('nodemailer');

const RABBITMQ_URL = 'amqp://localhost';
const QUEUE_NAME = 'email_queue';


const MAILTRAP_USER = '4541ccd0398506'; 
const MAILTRAP_PASS = 'd743a1540341ce'; 
const RECEIVER_EMAIL = 'destino@exemplo.com';

const transporter = nodemailer.createTransport({
    host: "sandbox.smtp.mailtrap.io",
    port: 2525,
    secure: false, 
    auth: {
        user: MAILTRAP_USER,
        pass: MAILTRAP_PASS
    }
});


async function startConsumer() {
    let connection;
    try {
        connection = await amqp.connect(RABBITMQ_URL);
        const channel = await connection.createChannel();

        
        await channel.assertQueue(QUEUE_NAME, { durable: true });
        
        channel.prefetch(1); 
        
        console.log(` [*] [CONSUMER] Esperando mensagens na fila '${QUEUE_NAME}'.`);

        channel.consume(QUEUE_NAME, async (msg) => {
            if (msg !== null) {
                const content = msg.content.toString();
                console.log(` [x] [CONSUMER] Recebido: ${content}`);
                
                try {
                    const messageData = JSON.parse(content);
                    
                    
                    await sendEmail(messageData);

                    
                    channel.ack(msg);
                    console.log(` [✓] [CONSUMER] Mensagem processada e ACK enviado.`);

                } catch (error) {
                    console.error(' [!] [CONSUMER] Erro ao processar ou enviar e-mail:', error.message);
                    
                    
                }
            }
        }, {
            noAck: false 
        });

    } catch (error) {
        console.error(" [CRITICAL] Erro ao conectar ao RabbitMQ. Tentando reconectar em 5s...", error.message);
        setTimeout(startConsumer, 5000); 
    }
}


async function sendEmail(data) {
    const mailOptions = {
        from: '"Contato do Site" <contato@seuprojeto.com>',
        to: RECEIVER_EMAIL,
        subject: `Nova Mensagem de Contato de: ${data.senderName}`,
        html: `
            <h2>Nova Mensagem Recebida</h2>
            <p><strong>Nome:</strong> ${data.senderName}</p>
            <p><strong>Data:</strong> ${new Date(data.date).toLocaleString('pt-BR')}</p>
            <hr>
            <h3>Descrição:</h3>
            <p>${data.body.replace(/\n/g, '<br>')}</p>
        `
    };

    const info = await transporter.sendMail(mailOptions);
    console.log(` [✓] E-mail enviado com sucesso! ID da mensagem: ${info.messageId}`);
}

startConsumer();