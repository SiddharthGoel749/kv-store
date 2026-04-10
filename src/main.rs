use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TokioBufReader};
use tokio::net::TcpListener;

// i learned about append only logs from a blog post about bitcask
// basically instead of overwriting old values we just keep appending
// and build an index in memory to find the latest value for any key

#[derive(Clone)]
struct KvStore {
    // this hashmap keeps track of where each key's value is in the log file
    index: Arc<Mutex<HashMap<String, String>>>,
    log_path: String,
}

impl KvStore {
    fn new(path: &str) -> KvStore {
        let mut index = HashMap::new();

        // on startup we read the whole log file and rebuild the index
        // not the most efficient but works fine for now
        if let Ok(file) = File::open(path) {
            let reader = BufReader::new(file);
            for line in reader.lines() {
                if let Ok(line) = line {
                    // each line is stored as "SET key value" or "DELETE key"
                    let parts: Vec<&str> = line.splitn(3, ' ').collect();
                    if parts.len() >= 2 {
                        match parts[0] {
                            "SET" => {
                                if parts.len() == 3 {
                                    index.insert(parts[1].to_string(), parts[2].to_string());
                                }
                            }
                            "DELETE" => {
                                index.remove(parts[1]);
                            }
                            _ => {} // ignore anything weird
                        }
                    }
                }
            }
        }

        println!("loaded {} keys from log", index.len());

        KvStore {
            index: Arc::new(Mutex::new(index)),
            log_path: path.to_string(),
        }
    }

    fn get(&self, key: &str) -> Option<String> {
        let index = self.index.lock().unwrap();
        index.get(key).cloned()
    }

    fn set(&self, key: &str, value: &str) -> Result<(), String> {
        // first write to the log file so we dont lose data if we crash
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log_path)
            .map_err(|e| e.to_string())?;

        writeln!(file, "SET {} {}", key, value).map_err(|e| e.to_string())?;

        // then update the in memory index
        let mut index = self.index.lock().unwrap();
        index.insert(key.to_string(), value.to_string());

        Ok(())
    }

    fn delete(&self, key: &str) -> Result<(), String> {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log_path)
            .map_err(|e| e.to_string())?;

        writeln!(file, "DELETE {}", key).map_err(|e| e.to_string())?;

        let mut index = self.index.lock().unwrap();
        index.remove(key);

        Ok(())
    }

    // compaction basically rewrites the log file but only with the latest
    // value for each key. without this the file just grows forever
    fn compact(&self) -> Result<(), String> {
        println!("starting compaction...");

        let index = self.index.lock().unwrap();

        // write everything fresh into a temp file
        let tmp_path = format!("{}.tmp", self.log_path);
        let mut tmp = File::create(&tmp_path).map_err(|e| e.to_string())?;

        for (key, value) in index.iter() {
            writeln!(tmp, "SET {} {}", key, value).map_err(|e| e.to_string())?;
        }

        // swap the temp file with the real log
        std::fs::rename(&tmp_path, &self.log_path).map_err(|e| e.to_string())?;

        println!("compaction done, {} keys kept", index.len());
        Ok(())
    }
}

// handles one client connection
// protocol is super simple: just send "GET key", "SET key value", "DELETE key"
async fn handle_client(
    stream: tokio::net::TcpStream,
    store: KvStore,
) {
    let (reader, mut writer) = stream.into_split();
    let mut reader = TokioBufReader::new(reader);
    let mut line = String::new();

    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) => break, // client disconnected
            Ok(_) => {
                let trimmed = line.trim();
                let parts: Vec<&str> = trimmed.splitn(3, ' ').collect();

                let response = match parts.as_slice() {
                    ["GET", key] => {
                        match store.get(key) {
                            Some(val) => format!("OK {}\n", val),
                            None => "NOT_FOUND\n".to_string(),
                        }
                    }
                    ["SET", key, value] => {
                        match store.set(key, value) {
                            Ok(_) => "OK\n".to_string(),
                            Err(e) => format!("ERROR {}\n", e),
                        }
                    }
                    ["DELETE", key] => {
                        match store.delete(key) {
                            Ok(_) => "OK\n".to_string(),
                            Err(e) => format!("ERROR {}\n", e),
                        }
                    }
                    _ => "UNKNOWN COMMAND\n".to_string(),
                };

                if writer.write_all(response.as_bytes()).await.is_err() {
                    break;
                }
            }
            Err(_) => break,
        }
    }
}

#[tokio::main]
async fn main() {
    let store = KvStore::new("kv.log");

    // run compaction in background every 30 seconds
    // TODO: figure out a smarter trigger than just time
    let store_clone = store.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(tokio::time::Duration::from_secs(30)).await;
            if let Err(e) = store_clone.compact() {
                eprintln!("compaction failed: {}", e);
            }
        }
    });

    let listener = TcpListener::bind("127.0.0.1:7878").await.unwrap();
    println!("server running on port 7878");

    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                println!("new connection from {}", addr);
                let store = store.clone();
                // spawn a new task for each client so they dont block each other
                tokio::spawn(async move {
                    handle_client(stream, store).await;
                });
            }
            Err(e) => {
                eprintln!("failed to accept: {}", e);
            }
        }
    }
}