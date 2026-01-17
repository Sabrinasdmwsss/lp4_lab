use clap::{Parser, Subcommand};
use colored::*;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, Mutex};
use std::sync::Arc;

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Запуск сервера чата
    Server {
        /// Порт для прослушивания
        #[arg(short, long, default_value_t = 8080)]
        port: u16,
    },
    /// Подключение к серверу как клиент
    Client {
        /// Адрес сервера (например: 127.0.0.1:8080)
        #[arg(short, long)]
        address: String,
        /// Имя пользователя
        #[arg(short, long)]
        username: String,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Server { port } => {
            run_server(port).await?;
        }
        Commands::Client { address, username } => {
            run_client(&address, &username).await?;
        }
    }

    Ok(())
}

/// Запуск сервера
async fn run_server(port: u16) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(format!("0.0.0.0:{}", port)).await?;
    println!("{}", format!("Сервер запущен на порту {}", port).green().bold());
    
    // Создаем broadcast канал для рассылки сообщений всем клиентам
    let (tx, _) = broadcast::channel(100);
    
    loop {
        let (socket, addr) = listener.accept().await?;
        println!("{}", format!("Новое подключение: {}", addr).cyan());
        
        let tx = tx.clone();
        
        tokio::spawn(async move {
            handle_client(socket, tx).await;
        });
    }
}

/// Обработка подключения клиента
async fn handle_client(
    socket: TcpStream,
    tx: broadcast::Sender<String>,
) {
    let addr = socket.peer_addr().unwrap();
    let (mut reader, mut writer) = socket.into_split();
    
    // Читаем первое сообщение от клиента (имя пользователя)
    let mut username_buffer = String::new();
    let mut buf_reader = BufReader::new(&mut reader);
    
    if buf_reader.read_line(&mut username_buffer).await.is_ok() {
        let username = username_buffer.trim().to_string();
        println!("{}", format!("Клиент {} зарегистрирован как {}", addr, username).cyan());
        
        // Отправляем приветственное сообщение
        let welcome_msg = format!("Добро пожаловать в чат, {}!\n", username);
        let _ = writer.write_all(welcome_msg.as_bytes()).await;
        
        // Создаем подписчика для этой задачи
        let mut rx = tx.subscribe();
        
        // Задача для отправки сообщений клиенту
        let send_task = tokio::spawn(async move {
            while let Ok(msg) = rx.recv().await {
                if let Err(e) = writer.write_all(msg.as_bytes()).await {
                    eprintln!("Ошибка отправки клиенту {}: {}", addr, e);
                    break;
                }
            }
        });
        
        // Задача для получения сообщений от клиента
        let tx_clone = tx.clone();
        let username_clone = username.clone();
        let receive_task = tokio::spawn(async move {
            let mut buf_reader = BufReader::new(reader);
            let mut buffer = String::new();
            
            loop {
                buffer.clear();
                match buf_reader.read_line(&mut buffer).await {
                    Ok(0) => {
                        println!("{}", format!("Клиент {} отключился", username_clone).yellow());
                        let disconnect_msg = format!("{} покинул чат\n", username_clone);
                        let _ = tx_clone.send(disconnect_msg);
                        break;
                    }
                    Ok(_) => {
                        let msg = format!("{}: {}", username_clone, buffer);
                        println!("{}", format!("Получено от {}: {}", username_clone, buffer.trim()).dimmed());
                        let _ = tx_clone.send(msg);
                    }
                    Err(e) => {
                        eprintln!("Ошибка чтения от клиента {}: {}", username_clone, e);
                        break;
                    }
                }
            }
        });
        
        // Ждем завершения одной из задач
        tokio::select! {
            _ = send_task => {},
            _ = receive_task => {},
        }
    }
}

/// Запуск клиента
async fn run_client(address: &str, username: &str) -> Result<(), Box<dyn std::error::Error>> {
    let mut stream = TcpStream::connect(address).await?;
    println!("{}", format!("Подключено к серверу {}", address).green().bold());
    
    // Отправляем имя пользователя серверу
    stream.write_all(format!("{}\n", username).as_bytes()).await?;
    
    let (reader, mut writer) = stream.into_split();
    
    // Создаем канал для синхронизации вывода
    let stdout_mutex = Arc::new(Mutex::new(()));
    
    // Задача для чтения сообщений от сервера
    let stdout_mutex_clone = Arc::clone(&stdout_mutex);
    let username_clone = username.to_string();
    let receive_task = tokio::spawn(async move {
        let mut buf_reader = BufReader::new(reader);
        let mut buffer = String::new();
        
        loop {
            buffer.clear();
            match buf_reader.read_line(&mut buffer).await {
                Ok(0) => {
                    println!("{}", "Сервер отключился".red().bold());
                    break;
                }
                Ok(_) => {
                    let _lock = stdout_mutex_clone.lock().await;
                    
                    // Проверяем, адресовано ли сообщение текущему пользователю
                    if buffer.contains(&format!("@{}", username_clone)) {
                        // Подсветка для личных сообщений
                        print!("{}", buffer.bright_yellow().bold());
                    } else if buffer.starts_with(&format!("{}:", username_clone)) {
                        // Подсветка собственных сообщений
                        print!("{}", buffer.bright_green());
                    } else if buffer.contains("покинул чат") || buffer.contains("Добро пожаловать") {
                        // Системные сообщения
                        print!("{}", buffer.cyan());
                    } else {
                        // Обычные сообщения
                        print!("{}", buffer);
                    }
                    
                    // Выводим приглашение для ввода
                    print!("{}", "> ".bright_blue());
                    let _ = std::io::Write::flush(&mut std::io::stdout());
                }
                Err(e) => {
                    eprintln!("Ошибка чтения от сервера: {}", e);
                    break;
                }
            }
        }
    });
    
    // Задача для отправки сообщений
    let send_task = tokio::spawn(async move {
        let stdin = tokio::io::stdin();
        let mut stdin_reader = BufReader::new(stdin);
        let mut buffer = String::new();
        
        // Выводим начальное приглашение
        {
            let _lock = stdout_mutex.lock().await;
            print!("{}", "> ".bright_blue());
            let _ = std::io::Write::flush(&mut std::io::stdout());
        }
        
        loop {
            buffer.clear();
            match stdin_reader.read_line(&mut buffer).await {
                Ok(0) => break, // Ctrl+D
                Ok(_) => {
                    let trimmed = buffer.trim();
                    if !trimmed.is_empty() {
                        if trimmed == "/exit" || trimmed == "/quit" {
                            println!("{}", "Выход из чата".yellow());
                            break;
                        }
                        
                        // Отправляем сообщение на сервер
                        if let Err(e) = writer.write_all(format!("{}\n", trimmed).as_bytes()).await {
                            eprintln!("Ошибка отправки сообщения: {}", e);
                            break;
                        }
                        
                        // Обновляем приглашение для ввода
                        let _lock = stdout_mutex.lock().await;
                        print!("{}", "> ".bright_blue());
                        let _ = std::io::Write::flush(&mut std::io::stdout());
                    } else {
                        // Пустое сообщение - просто обновляем приглашение
                        let _lock = stdout_mutex.lock().await;
                        print!("{}", "> ".bright_blue());
                        let _ = std::io::Write::flush(&mut std::io::stdout());
                    }
                }
                Err(e) => {
                    eprintln!("Ошибка чтения ввода: {}", e);
                    break;
                }
            }
        }
    });
    
    // Ждем завершения одной из задач
    tokio::select! {
        _ = receive_task => {},
        _ = send_task => {},
    }
    
    Ok(())
}