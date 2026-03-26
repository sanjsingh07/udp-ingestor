mod parser;
mod metrics;
use parser::{parse_packet, OwnedPacket, Packet, parse_packet_into_owned};
use metrics::LatencyMetrics;
use std::{str, sync::Arc};
use tokio::{net::UdpSocket, sync::mpsc, time::{Instant, sleep, Duration}};

//
// level 6 --
//

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> std::io::Result<()> {

    // let (tx, mut rx) = mpsc::channel::<Vec<u8>>(100); // Queue size = 100 packets
    let (tx, mut rx) = mpsc::channel::<(Vec<u8>, std::net::SocketAddr)>(100);

    let socket = UdpSocket::bind("0.0.0.0:8080").await?;
    let r = Arc::new(socket);
    // let tx_clone = tx.clone();
    println!("UDP server listening on 0.0.0.0:8080");

    let metrics = LatencyMetrics::new();
    let metrics_clone = metrics.clone();

    // printing latency stats, every 5 sec
    tokio::spawn(async move {
        loop {
            sleep(Duration::from_secs(5)).await;
            metrics_clone.print_stats();
        }
    });

    for i in 0..4 {
        let sock = r.clone(); // clone sock for this thread
        let metrics = metrics.clone(); // clone matric for this thread
        let tx_clone = tx.clone();

        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            loop {
                let start = Instant::now();
                if let Ok((len, addr)) = sock.recv_from(&mut buf).await {

                    // Try to send the packet to the queue
                    if let Err(_) = tx_clone.send((buf[..len].to_vec(), addr)).await {
                        // If sending fails, it means the buffer is full
                        println!("[Thread {}] Buffer is full! Dropping packet", i);
                    } else {
                        metrics.record(start.elapsed().as_micros() as u64);
                    }

                } else {
                    // Handle socket read errors (not critical)
                    println!("[Thread {}] Error receiving data", i);
                }
            }
        });
    }

    let sock = r.clone(); // reuse same socket to send response

    // i belive this should be in the loop since that would give us 4 processing threads
    // but for example we can just roll with it
    tokio::spawn(async move {
        while let Some((rc_packet, addr)) = rx.recv().await {
            // Process the packet here, in your case, parse and handle
            if let Some(packet) = parse_packet(&rc_packet) {
                
                println!(
                    "ID={} Payload={:?} from {}",
                    packet.msg_id,
                    std::str::from_utf8(packet.payload).unwrap_or("<bin>"),
                    addr
                );

                // Build ACK response
                let reply = format!("ACK:{}", packet.msg_id);

                // Send reply to sender
                if let Err(e) = sock.send_to(reply.as_bytes(), addr).await {
                    eprintln!("Failed to send ACK to {}: {}", addr, e);
                }

            }
        }
    });

    tokio::signal::ctrl_c().await.unwrap();
    Ok(())
}






//
// level 5 optimization, tbh this optimaztion didn't really helped.
//

// #[tokio::main(flavor = "multi_thread", worker_threads = 4)]
// async fn main() -> std::io::Result<()> {

//     // let (tx, mut rx) = mpsc::channel::<Vec<u8>>(100); // Queue size = 100 packets
//     let (tx, mut rx) = mpsc::channel::<OwnedPacket>(100); // Queue size = 100 packets

//     let socket = UdpSocket::bind("0.0.0.0:8080").await?;
//     let r = Arc::new(socket);
//     // let tx_clone = tx.clone();
//     println!("UDP server listening on 0.0.0.0:8080");

//     let metrics = LatencyMetrics::new();
//     let metrics_clone = metrics.clone();

//     // printing latency stats, every 5 sec
//     tokio::spawn(async move {
//         loop {
//             sleep(Duration::from_secs(5)).await;
//             metrics_clone.print_stats();
//         }
//     });

//     for i in 0..4 {
//         let sock = r.clone(); // clone sock for this thread
//         let metrics = metrics.clone(); // clone matric for this thread
//         let tx_clone = tx.clone();

//         tokio::spawn(async move {
//             let mut buf = [0u8; 2048];
//             loop {
//                 let start = Instant::now();
//                 if let Ok((len, addr)) = sock.recv_from(&mut buf).await {

//                     if let Some(parsed) = parse_packet_into_owned(&buf[..len]) {
//                         // Try to send the packet to the queue
//                         if tx_clone.try_send(parsed).is_err() {
//                             println!("[Thread {}] Queue full, dropping packet", i);
//                         }
//                     } else {
//                         println!("[Thread {}] Invalid packet", i);
//                     }

//                     metrics.record(start.elapsed().as_micros() as u64);

//                 } else {
//                     // Handle socket read errors (not critical)
//                     println!("[Thread {}] Error receiving data", i);
//                 }
//             }
//         });
//     }

//     // i belive this should be in the loop since that would give us 4 processing threads
//     // but for example we can just roll with it
//     tokio::spawn(async move {
//         while let Some(rc_packet) = rx.recv().await {
//             // Process the packet here, in your case, parse and handle
//             println!(
//                 "ID={} Payload={:?}",
//                 rc_packet.msg_id,
//                 std::str::from_utf8(&rc_packet.payload).unwrap_or("<bin>")
//             );
//         }
//     });

//     tokio::signal::ctrl_c().await.unwrap();
//     Ok(())
// }



//
// level 5 code, adds up bounded Q to handle backpressure and packet drop, will increase the µs by 2-3 µs but will be more consistent
//

// #[tokio::main(flavor = "multi_thread", worker_threads = 4)]
// async fn main() -> std::io::Result<()> {

//     let (tx, mut rx) = mpsc::channel::<Vec<u8>>(100); // Queue size = 100 packets

//     let socket = UdpSocket::bind("0.0.0.0:8080").await?;
//     let r = Arc::new(socket);
//     // let tx_clone = tx.clone();
//     println!("UDP server listening on 0.0.0.0:8080");

//     let metrics = LatencyMetrics::new();
//     let metrics_clone = metrics.clone();

//     // printing latency stats, every 5 sec
//     tokio::spawn(async move {
//         loop {
//             sleep(Duration::from_secs(5)).await;
//             metrics_clone.print_stats();
//         }
//     });

//     for i in 0..4 {
//         let sock = r.clone(); // clone sock for this thread
//         let metrics = metrics.clone(); // clone matric for this thread
//         let tx_clone = tx.clone();

//         tokio::spawn(async move {
//             let mut buf = [0u8; 2048];
//             loop {
//                 let start = Instant::now();
//                 if let Ok((len, addr)) = sock.recv_from(&mut buf).await {

//                     // Try to send the packet to the queue
//                     if let Err(_) = tx_clone.send(buf[..len].to_vec()).await {
//                         // If sending fails, it means the buffer is full
//                         println!("[Thread {}] Buffer is full! Dropping packet", i);
//                     } else {
//                         metrics.record(start.elapsed().as_micros() as u64);
//                     }

//                     // metrics.record(start.elapsed().as_micros() as u64);

//                 } else {
//                     // Handle socket read errors (not critical)
//                     println!("[Thread {}] Error receiving data", i);
//                 }
//             }
//         });
//     }

//     // i belive this should be in the loop since that would give us 4 processing threads
//     // but for example we can just roll with it
//     tokio::spawn(async move {
//         while let Some(rc_packet) = rx.recv().await {
//             // Process the packet here, in your case, parse and handle
//             if let Some(packet) = parse_packet(&rc_packet) {
                
//                 println!(
//                     "ID={} Payload={:?}",
//                     packet.msg_id,
//                     std::str::from_utf8(packet.payload).unwrap_or("<bin>")
//                 );

//             }
//         }
//     });

//     tokio::signal::ctrl_c().await.unwrap();
//     Ok(())
// }




//
// level 4 code, 1 µs latency but will drop significant packets
//

// #[tokio::main(flavor = "multi_thread", worker_threads = 4)]
// async fn main() -> std::io::Result<()> {

//     let (tx, mut rx) = mpsc::channel::<Vec<u8>>(100); // Queue size = 100 packets

//     let socket = UdpSocket::bind("0.0.0.0:8080").await?;
//     let r = Arc::new(socket);
//     // let tx_clone = tx.clone();
//     println!("UDP server listening on 0.0.0.0:8080");

//     let metrics = LatencyMetrics::new();
//     let metrics_clone = metrics.clone();

//     // printing latency stats, every 5 sec
//     tokio::spawn(async move {
//         loop {
//             sleep(Duration::from_secs(5)).await;
//             metrics_clone.print_stats();
//         }
//     });

//     for i in 0..4 {
//         let sock = r.clone(); // clone sock for this thread
//         let metrics = metrics.clone(); // clone matric for this thread
//         let tx_clone = tx.clone();

//         tokio::spawn(async move {
//             let mut buf = [0u8; 2048];
//             loop {
//                 let start = Instant::now();
//                 if let Ok((len, addr)) = sock.recv_from(&mut buf).await {
//                     let elapsed = start.elapsed().as_micros() as u64;

//                     if let Some(packet) = parse_packet(&buf[..len]) {
//                         metrics.record(elapsed);
//                         println!(
//                             "[Thread {}] ID={} Payload={:?} | Latency: {}µs",
//                             i,
//                             packet.msg_id,
//                             std::str::from_utf8(packet.payload).unwrap_or("<bin>"),
//                             elapsed
//                         );
//                     } else {
//                         println!("[Thread {}] Invalid packet from {}", i, addr);
//                     }
//                 } else {
//                     // Handle socket read errors (not critical)
//                     println!("[Thread {}] Error receiving data", i);
//                 }
//             }
//         });
//     }

//     tokio::signal::ctrl_c().await.unwrap();
//     Ok(())
// }



//
// This one is zero-copy parsing 
//

// mod parser;
// use parser::parse_packet;

// use tokio::{net::UdpSocket, time::Instant};
// use std::{str, sync::Arc};

// #[tokio::main(flavor = "multi_thread", worker_threads = 4)]
// async fn main() -> std::io::Result<()> {
//     let socket = UdpSocket::bind("0.0.0.0:8080").await?;
//     let r = Arc::new(socket);
//     println!("UDP server listening on 0.0.0.0:8080");

//     for i in 0..4 {
//         let sock = r.clone();
//         tokio::spawn(async move {
//             let mut buf = [0u8; 2048];

//             loop {
//                 let start = Instant::now();
//                 if let Ok((len, addr)) = sock.recv_from(&mut buf).await {
//                     if let Some(packet) = parse_packet(&buf[..len]) {
//                         let elapsed = start.elapsed();
//                         println!(
//                             "[Thread {}] ID={} TS={} Payload={:?} | from {} | {:?}",
//                             i,
//                             packet.msg_id,
//                             packet.timestamp,
//                             std::str::from_utf8(packet.payload).unwrap_or("<bin>"),
//                             addr,
//                             elapsed
//                         );
//                     } else {
//                         println!("[Thread {}] Invalid packet from {}", i, addr);
//                     }
//                 }
//             }
//         });
//     }

//     tokio::signal::ctrl_c().await.unwrap();
//     Ok(())
// }


//
// /// Multi_threaded
//


// use tokio::{net::UdpSocket, time::Instant};
// use std::{str, sync::Arc};

// #[tokio::main(flavor = "multi_thread", worker_threads = 4)]
// async fn main() -> std::io::Result<()> {
//     let socket = UdpSocket::bind("0.0.0.0:8080").await?;
//     let r = Arc::new(socket);
//     //  let s = r.clone();
//     println!("Server started on 0.0.0.0:8080");

//     for _ in 0..4 {
//         // let sock = socket.try_clone().unwrap(); // Clone socket
//         let sock = r.clone();
//         tokio::spawn(async move {
//             let mut buf = [0u8; 2048];
//             loop {
//                 let start = Instant::now();
//                 if let Ok((len, addr)) = sock.recv_from(&mut buf).await {
//                     let elapsed = start.elapsed();
//                     let msg = str::from_utf8(&buf[..len]).unwrap_or("<invalid>");
//                     println!("{} | from {} | {:?}", msg, addr, elapsed);
//                 }
//             }
//         });
//     }

//     tokio::signal::ctrl_c().await.unwrap();
//     Ok(())
// }


//
// /// Single Thread
//

// #[tokio::main]
// async fn main() -> std::io::Result<()> {
//     let socket = UdpSocket::bind("0.0.0.0:8080").await?;
//     let mut buf = [0u8; 2048];

//     // loop {
//     //     let (len, addr) = socket.recv_from(&mut buf).await?;
//     //     let now = Instant::now();

//     //     let data = &buf[..len];
//     //     if let Ok(msg) = str::from_utf8(data) {
//     //         println!("Received: '{}' from {}, time: {:?}", msg, addr, now.elapsed());
//     //     }
//     // }

//     loop {
//         let start = Instant::now();
//         let (len, addr) = socket.recv_from(&mut buf).await?;
//         let elapsed = start.elapsed(); // Time it took to receive and process

//         let data = &buf[..len];
//         let msg = str::from_utf8(data).unwrap_or("<invalid utf8>");

//         println!(
//             "From {}: '{}' | Processing time: {:?}",
//             addr, msg, elapsed
//         );
//     }
// }