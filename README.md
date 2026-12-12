# Puente

Transferencia efímera de archivos en vivo, con cifrado de extremo a extremo (AES-256-GCM).
El servidor (Rust/Axum) solo reenvía bytes cifrados en memoria; la clave viaja en el fragmento `#` del enlace y nunca llega al servidor.

    cargo run --release   # http://localhost:3000   (PORT para cambiarlo)
