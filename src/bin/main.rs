#![no_std]
#![no_main]
#![deny(
    clippy::mem_forget,
    reason = "mem::forget is generally not safe to do with esp_hal types, especially those \
    holding buffers for the duration of a data transfer."
)]

use core::str::FromStr;

use defmt::info;
use embassy_executor::Spawner;
use embassy_time::{Duration, Timer};
use esp_hal::clock::CpuClock;
use esp_hal::timer::timg::TimerGroup;
use {esp_backtrace as _, esp_println as _};

//use blocking_network_stack::Stack;

use esp_alloc as _;
use esp_backtrace as _;
#[cfg(target_arch = "riscv32")]
use esp_hal::{
    rng::Rng,
    time::{self},
};
use esp_println::{print, println};

use esp_radio::{
    Controller,
    wifi::{
        ClientConfig, Interfaces, ModeConfig, ScanConfig, WifiController, WifiDevice, WifiEvent,
        WifiStaState,
    },
};
use smoltcp::iface::{Interface, SocketSet, SocketStorage};

use embassy_net::{
    Config, IpAddress, IpEndpoint, Runner, Stack, StackResources,
    tcp::client::{TcpClient, TcpClientState},
};

use rust_mqtt::{
    buffer::AllocBuffer,
    config::{KeepAlive, SessionExpiryInterval},
};

use esp_hal::gpio::Level;
use esp_hal::peripherals;
use esp_hal::rmt::{PulseCode, Rmt, TxChannelConfig, TxChannelCreator};

macro_rules! mk_static {
    ($t:ty,$val:expr) => {{
        static STATIC_CELL: static_cell::StaticCell<$t> = static_cell::StaticCell::new();
        #[deny(unused_attributes)]
        let x = STATIC_CELL.uninit().write(($val));
        x
    }};
}
use embassy_sync::blocking_mutex::raw::CriticalSectionRawMutex;
use embassy_sync::channel::{Channel, Receiver, Sender}; // Or ThreadModeRawMutex

static MESSAGE_CHANNEL: Channel<CriticalSectionRawMutex, u32, 8> = Channel::new();

//static STATE: StaticCell<TcpClientState<3, 1024, 1024>> = StaticCell::new();
const SSID: &str = env!("SSID");
const PASSWORD: &str = env!("PASSWORD");
extern crate alloc;

// This creates a default app-descriptor required by the esp-idf bootloader.
// For more information see: <https://docs.espressif.com/projects/esp-idf/en/stable/esp32/api-reference/system/app_image_format.html#application-description>
esp_bootloader_esp_idf::esp_app_desc!();
const BUFFER_SIZE: usize = 1024;

#[esp_rtos::main]
async fn main(spawner: Spawner) -> ! {
    // generator version: 1.0.1

    let config = esp_hal::Config::default().with_cpu_clock(CpuClock::max());
    let peripherals = esp_hal::init(config);

    esp_alloc::heap_allocator!(#[esp_hal::ram(reclaimed)] size: 65536);

    let timg0 = TimerGroup::new(peripherals.TIMG0);
    let sw_interrupt =
        esp_hal::interrupt::software::SoftwareInterruptControl::new(peripherals.SW_INTERRUPT);
    esp_rtos::start(timg0.timer0, sw_interrupt.software_interrupt0);

    info!("Embassy initialized!");

    // TODO: Spawn some tasks
    let _ = spawner;

    // LED
    spawner
        .spawn(led_task(peripherals.RMT, peripherals.GPIO8))
        .unwrap();

    let esp_radio_ctrl = &*mk_static!(Controller<'static>, esp_radio::init().unwrap());

    let (controller, interfaces) =
        esp_radio::wifi::new(&esp_radio_ctrl, peripherals.WIFI, Default::default()).unwrap();

    let sta_device = interfaces.sta;

    let rng = Rng::new();

    let mut sta_socket_set_entries: [SocketStorage; 3] = Default::default();
    let mut sta_socket_set = SocketSet::new(&mut sta_socket_set_entries[..]);
    sta_socket_set.add(smoltcp::socket::dhcpv4::Socket::new());

    let config = embassy_net::Config::dhcpv4(Default::default());
    let seed = (rng.random() as u64) << 32 | rng.random() as u64;
    let (stack, runner) = embassy_net::new(
        sta_device,
        config,
        mk_static!(StackResources<3>, StackResources::<3>::new()),
        seed,
    );
    spawner.spawn(connection(controller)).ok();
    spawner.spawn(net_task(runner)).ok();

    loop {
        if stack.is_link_up() {
            break;
        }
        info!("link not up");
        Timer::after(Duration::from_millis(500)).await;
    }

    println!("Waiting to get IP address...");
    loop {
        if let Some(config) = stack.config_v4() {
            println!("Got IP: {}", config.address);
            break;
        }
        Timer::after(Duration::from_millis(500)).await;
    }

    //let state = STATE.init(TcpClientState::new());
    let mut tx_buffer = [0u8; BUFFER_SIZE];
    let mut rx_buffer = [0u8; BUFFER_SIZE];

    //let tcp_client : TcpClient<'_, 3, BUFFER_SIZE, BUFFER_SIZE> = embassy_net::tcp::client::TcpClient::new(stack, state); //let tcp_client = TcpClient::new(stack, &state);
    let endpoint = IpEndpoint::new(IpAddress::v4(192, 168, 50, 99), 1883);
    loop {
        let mut tcp_socket =
            embassy_net::tcp::TcpSocket::new(stack, &mut tx_buffer, &mut rx_buffer);
        if let Err(e) = tcp_socket.connect(endpoint).await {
            info!("not connect");

            Timer::after(Duration::from_secs(1)).await;
            continue;
        }
        info!("Connected to {:?}", tcp_socket.remote_endpoint());

        let mut buffer = AllocBuffer;
        const RECV_MAX: usize = 10;
        const SEND_MAX: usize = 10;
        let session: rust_mqtt::session::Session<RECV_MAX, SEND_MAX> =
            rust_mqtt::session::Session {
                pending_client_publishes: heapless::Vec::new(),
                pending_server_publishes: heapless::Vec::new(),
            };
        // rust_mqtt::session::Session::default();

        let mut mqtt_client: rust_mqtt::client::Client<
            '_,                          // 라이프타임 (보통은 컴파일러가 알아서 하라고 둠)
            embassy_net::tcp::TcpSocket, // N: Transport
            AllocBuffer,                 // B: BufferProvider
            5,                           // MAX_SUBSCRIBES
            10,                          // RECEIVE_MAXIMUM
            10,                          // SEND_MAXIMUM
        > = rust_mqtt::client::Client::with_session(session, &mut buffer);

        // 1. 연결 옵션 설정 (Keep Alive 등)
        let mut options = rust_mqtt::client::options::ConnectOptions {
            clean_start: true,
            keep_alive: KeepAlive::Seconds(60),
            session_expiry_interval: SessionExpiryInterval::NeverEnd,
            user_name: None,
            password: None,
            will: None,
        };
        // 2. Client Identifier (ID) 만들기
        // MqttString은 문자열을 MQTT 규격에 맞게 감싼 녀석이라곰.
        let client_id = rust_mqtt::types::MqttString::from_slice("bear").unwrap();
        match mqtt_client
            .connect(tcp_socket, &mut options, Some(client_id))
            .await
        {
            Ok(c) => {
                println!("Connected to server: {:?}", c);
            }
            Err(e) => {
                println!("Failed to connect to server: {:?}", e);
                continue;
            }
        };
        // 1. 개별 구독 설정 만들기
        let sub_opts = rust_mqtt::client::options::SubscriptionOptions {
            retain_handling: rust_mqtt::client::options::RetainHandling::AlwaysSend,
            retain_as_published: false,
            no_local: true,                         // 내가 보낸 건 내가 안 받겠곰!
            qos: rust_mqtt::types::QoS::AtMostOnce, // QoS 0
        };

        // 2. 주제 필터 만들기
        //
        let led_mqtt_str = rust_mqtt::types::MqttString::from_slice("led").unwrap();
        let filter = unsafe { rust_mqtt::types::TopicName::new_unchecked(led_mqtt_str.clone()) };
        let filter: rust_mqtt::types::TopicFilter = rust_mqtt::types::TopicFilter::from(filter);
        // 구독 요청 보내기!
        match mqtt_client.subscribe(filter.clone().into(), sub_opts).await {
            Ok(_) => defmt::info!("구독 성공! 이제 메시지를 기다린다곰! 🍯"),
            Err(e) => println!("구독 실패라곰... 에러 {:?}", e),
        }
        let mut is_broken: bool = false;
        loop {
            match mqtt_client.poll().await {
                Ok(rust_mqtt::client::event::Event::PublishComplete(_)) => {
                    info!("Publish complete");
                    break;
                }
                Ok(rust_mqtt::client::event::Event::Publish(packet)) => {
                    let topic = packet.topic; // 메시지가 온 주제(Topic)
                    let payload = packet.message; // 실제 데이터(Byte slice)
                    let bytes_slice: &[u8] = &payload[..];

                    println!("주제: {:?}, 데이터: {:?}", topic, payload);
                    if topic == led_mqtt_str {
                        if let Ok(hex_str) = core::str::from_utf8(bytes_slice) {
                            // 3. '#' 기호를 제거하곰! (첫 번째 글자 제외)
                            let clean_hex = &hex_str[1..];

                            // 4. 16진수 문자열을 u32로 변환하곰! 🐻✨
                            match u32::from_str_radix(clean_hex, 16) {
                                Ok(color_value) => {
                                    println!(
                                        "변환된 숫자: {:06x} (10진수: {})",
                                        color_value, color_value
                                    );

                                    let sender = MESSAGE_CHANNEL.sender();

                                    // Send data, will wait if channel is full (backpressure)
                                    sender.send(color_value).await;
                                }
                                Err(_) => println!("숫자로 바꿀 수 없는 이상한 문자열이라곰! 🐻🚫"),
                            }
                        }
                    }
                }
                Ok(e) => println!("Received event {:?}", e),

                Err(e) => {
                    println!("Failed to poll: {:?}", e);
                    is_broken = true;
                    break;
                    // return;
                }
            }
        }
        if is_broken {
            continue;
        }
        break;
    }

    loop {
        info!("♘");
        Timer::after(Duration::from_secs(1)).await;
    }

    // for inspiration have a look at the examples at https://github.com/esp-rs/esp-hal/tree/esp-hal-v1.0.0/examples/src/bin
}

#[embassy_executor::task]
async fn net_task(mut runner: Runner<'static, WifiDevice<'static>>) {
    runner.run().await
}

#[embassy_executor::task]
async fn connection(mut controller: WifiController<'static>) {
    println!("start connection task");
    println!("Device capabilities: {:?}", controller.capabilities());
    loop {
        match esp_radio::wifi::sta_state() {
            WifiStaState::Connected => {
                // wait until we're no longer connected
                controller.wait_for_event(WifiEvent::StaDisconnected).await;
                Timer::after(Duration::from_millis(5000)).await
            }
            _ => {}
        }
        if !matches!(controller.is_started(), Ok(true)) {
            let client_config = ModeConfig::Client(
                ClientConfig::default()
                    .with_ssid(SSID.into())
                    .with_password(PASSWORD.into()),
            );
            controller.set_config(&client_config).unwrap();
            println!("Starting wifi");
            controller.start_async().await.unwrap();
            println!("Wifi started!");

            println!("Scan");
            let scan_config = ScanConfig::default().with_max(10);
            let result = controller
                .scan_with_config_async(scan_config)
                .await
                .unwrap();
            for ap in result {
                println!("{:?}", ap);
            }
        }
        println!("About to connect...");

        match controller.connect_async().await {
            Ok(_) => println!("Wifi connected!"),
            Err(e) => {
                println!("Failed to connect to wifi: {e:?}");
                Timer::after(Duration::from_millis(5000)).await
            }
        }
    }
}

fn parse_ip(ip: &str) -> [u8; 4] {
    let mut result = [0u8; 4];
    for (idx, octet) in ip.split(".").into_iter().enumerate() {
        result[idx] = u8::from_str_radix(octet, 10).unwrap();
    }
    result
}

// some smoltcp boilerplate
fn timestamp() -> smoltcp::time::Instant {
    smoltcp::time::Instant::from_micros(
        esp_hal::time::Instant::now()
            .duration_since_epoch()
            .as_micros() as i64,
    )
}

pub fn create_interface(device: &mut esp_radio::wifi::WifiDevice) -> smoltcp::iface::Interface {
    // users could create multiple instances but since they only have one WifiDevice
    // they probably can't do anything bad with that
    smoltcp::iface::Interface::new(
        smoltcp::iface::Config::new(smoltcp::wire::HardwareAddress::Ethernet(
            smoltcp::wire::EthernetAddress::from_bytes(&device.mac_address()),
        )),
        device,
        timestamp(),
    )
}

fn rgb2pulsecode(r: u8, g: u8, b: u8) -> [PulseCode; 48] {
    // GRB MSB First 7~0

    fn color2pulse(color: u8) -> [PulseCode; 8] {
        let level1: u32 = 1;
        let level1 = level1 << 15;
        let level2: u32 = 0;
        let level2 = level2 << 31;
        let high: PulseCode = PulseCode({
            let length1: u32 = 16;
            let length1 = length1;
            let length2: u32 = 9;
            let length2 = length2 << 16;
            level1 | level2 | length1 | length2
        });

        let low: PulseCode = PulseCode({
            let length1: u32 = 8;
            let length1 = length1;
            let length2: u32 = 17;
            let length2 = length2 << 16;
            level1 | level2 | length1 | length2
        });

        let lowhigh: [PulseCode; 2] = [low, high];

        let mut ret: [PulseCode; 8] = [PulseCode(0); 8];
        for (idx, shift) in (0..8).rev().enumerate() {
            let pulse = lowhigh[((color >> shift) & 1) as usize];
            ret[idx] = pulse;
        }
        ret
    }
    let g = color2pulse(g);
    let r = color2pulse(r);
    let b = color2pulse(b);

    let mut grb: [PulseCode; 48] = [PulseCode(0); 48];
    grb[..8].copy_from_slice(&g);
    grb[8..16].copy_from_slice(&r);
    grb[16..24].copy_from_slice(&b);
    grb[47] = PulseCode::end_marker();
    grb
}

#[embassy_executor::task]
async fn led_task(
    rmt_peripheral: peripherals::RMT<'static>,
    gpio_pin: peripherals::GPIO8<'static>,
) {
    println!("{}", CpuClock::max() as u32);
    let freq = esp_hal::time::Rate::from_mhz(20);
    let rmt = Rmt::new(rmt_peripheral, freq);
    let rmt = match rmt {
        Ok(rmt) => rmt,
        Err(e) => {
            println!("{:?}", e);
            panic!()
        }
    };

    let channel = rmt.channel0;

    let mut channel = channel
        .configure_tx(
            gpio_pin,
            TxChannelConfig::default()
                .with_clk_divider(1)
                .with_idle_output_level(Level::Low)
                .with_idle_output(false)
                .with_carrier_modulation(false)
                .with_memsize(1),
        )
        .unwrap();

    loop {
        let led_color = MESSAGE_CHANNEL.receive().await;
        let r: u8 = (led_color >> 16) as u8;
        let g: u8 = (led_color >> 8) as u8;
        let b: u8 = (led_color >> 0) as u8;
        let pulse_code = rgb2pulsecode(r,g,b);
        let transaction = channel.transmit(&pulse_code);
        channel = transaction
            .map_err(|err| {
                println!("{:?}", err);
                err
            })
            .unwrap()
            .wait()
            .unwrap();
        Timer::after(Duration::from_secs(1)).await;
    }
}
