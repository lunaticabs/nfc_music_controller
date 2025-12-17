use indicatif::{ProgressBar, ProgressStyle};
use rodio::{Decoder, OutputStream, Sink, Source};
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use std::collections::HashMap;
use std::fs::File;
use std::io::BufReader;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time;

// --- 配置部分 ---
const BROKER_HOST: &str = "127.0.0.1";
const TOPIC: &str = "esp32/music";

struct AudioPlayer {
    sink: Sink,
    _stream: OutputStream,
    current_playing_flag: Arc<AtomicBool>,
    current_bar: Option<ProgressBar>,
}

impl AudioPlayer {
    fn new() -> Self {
        let (stream, stream_handle) =
            OutputStream::try_default().expect("无法获取默认音频输出设备");
        let sink = Sink::try_new(&stream_handle).expect("无法创建音频槽");

        Self {
            sink,
            _stream: stream,
            current_playing_flag: Arc::new(AtomicBool::new(false)),
            current_bar: None,
        }
    }

    fn play_file(&mut self, file_path: &str) {
        self.stop_internal(false);

        match File::open(file_path) {
            Ok(file) => {
                let file = BufReader::new(file);
                match Decoder::new(file) {
                    Ok(source) => {
                        let total_duration = source.total_duration();

                        self.sink.append(source);
                        self.sink.play();

                        let new_flag = Arc::new(AtomicBool::new(true));
                        self.current_playing_flag = new_flag.clone();

                        let filename = std::path::Path::new(file_path)
                            .file_name()
                            .unwrap()
                            .to_str()
                            .unwrap()
                            .to_string();

                        if let Some(duration) = total_duration {
                            let seconds = duration.as_secs();

                            let pb = ProgressBar::new(seconds);

                            let style = ProgressStyle::default_bar()
                                .template(
                                    "{spinner:.blue} [{elapsed_precise}] [{bar:40.cyan/blue}] {msg}",
                                )
                                .unwrap()
                                .progress_chars("#>-")
                                .tick_strings(&["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"]);

                            pb.set_style(style);

                            pb.enable_steady_tick(Duration::from_millis(500));

                            pb.set_message(format!("\n正在播放: {}", filename));
                            self.current_bar = Some(pb.clone());

                            tokio::spawn(async move {
                                for _ in 0..seconds {
                                    if !new_flag.load(Ordering::Relaxed) {
                                        return;
                                    }
                                    pb.inc(1);
                                    time::sleep(Duration::from_secs(1)).await;
                                }

                                if new_flag.load(Ordering::Relaxed) {
                                    pb.finish_with_message(format!("播放结束: {}", filename));
                                }
                            });
                        } else {
                            println!("正在播放 (无限流/未知时长): {}", filename);
                        }
                    }
                    Err(e) => println!("解码失败: {}", e),
                }
            }
            Err(e) => println!("找不到文件: {}", e),
        }
    }

    fn stop_playback(&mut self) {
        self.stop_internal(true);
    }

    fn stop_internal(&mut self, show_message: bool) {
        self.current_playing_flag.store(false, Ordering::Relaxed);

        if let Some(bar) = &self.current_bar {
            bar.finish_and_clear();
        }
        self.current_bar = None;

        if !self.sink.empty() {
            self.sink.stop();
        }

        if show_message {
            let pb = ProgressBar::new(1);

            pb.set_style(ProgressStyle::default_bar().template("{msg}").unwrap());

            pb.set_message("⏹  当前没有歌曲在播放 (等待刷卡...)");

            pb.tick();

            self.current_bar = Some(pb);
        }
    }
}

#[tokio::main]
async fn main() {
    let mut music_map: HashMap<String, String> = HashMap::new();

    music_map.insert(
        "5D 6E".to_string(),
        "./media/13 - 东方妖妖梦 BGM 原曲集（WAVE 版） p13 幽雅に咲かせ、墨染の桜　〜 Border of Life.mp3".to_string(),
    );
    music_map.insert(
        "2B 3C".to_string(),
        "./media/11 - 东方妖妖梦 BGM 原曲集（WAVE 版） p11 広有射怪鳥事　〜 Till When？.mp3"
            .to_string(),
    );
    music_map.insert("FF FF".to_string(), "PAUSE_CMD".to_string());

    let player = Arc::new(Mutex::new(AudioPlayer::new()));

    let mut mqttoptions = MqttOptions::new("rust-visual-player", BROKER_HOST, 1883);
    mqttoptions.set_keep_alive(Duration::from_secs(5));

    let (client, mut eventloop) = AsyncClient::new(mqttoptions, 10);
    client.subscribe(TOPIC, QoS::AtMostOnce).await.unwrap();

    println!("\x1B[2J\x1B[1;1H");
    println!("🎵 NFC 唱片机 🎵");
    println!("--------------------------------");

    loop {
        match eventloop.poll().await {
            Ok(notification) => {
                if let Event::Incoming(Packet::Publish(msg)) = notification {
                    if let Ok(uid_raw) = String::from_utf8(msg.payload.to_vec()) {
                        let uid = uid_raw.trim();

                        if let Some(target) = music_map.get(uid) {
                            let mut player_guard = player.lock().unwrap();

                            if target == "PAUSE_CMD" {
                                player_guard.stop_playback();
                            } else {
                                player_guard.play_file(target);
                            }
                        }
                    }
                }
            }
            Err(_) => {
                time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}
