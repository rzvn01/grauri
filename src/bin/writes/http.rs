//! A small client for one server that keeps its connection. Tests use it too.
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

pub struct Http {
    address: String,
    key: String,
    patience: Duration,
    stream: Option<BufReader<TcpStream>>,
}

fn odd(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

impl Http {
    /// `address` is like `127.0.0.1:6333`.
    pub fn new(address: &str, patience: Duration) -> Http {
        let key = std::env::var("GRAURI_API_KEY").unwrap_or_default();
        Http { address: address.into(), key, patience, stream: None }
    }

    /// Status and body of the answer. After an error it is unknown whether the request was
    /// carried out.
    pub fn send(&mut self, method: &str, path: &str, body: &str) -> io::Result<(u16, String)> {
        self.begin(method, path, body)?;
        self.finish()
    }

    /// Sends a request without waiting for its answer.
    pub fn begin(&mut self, method: &str, path: &str, body: &str) -> io::Result<()> {
        let mut stream = match self.stream.take() {
            Some(s) => s,
            None => {
                let s = TcpStream::connect(&self.address)?;
                s.set_nodelay(true)?;
                s.set_read_timeout(Some(self.patience))?;
                BufReader::new(s)
            }
        };
        let mut request = format!(
            "{method} {path} HTTP/1.1\r\nhost: {}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n",
            self.address,
            body.len()
        );
        if !self.key.is_empty() {
            request += &format!("api-key: {}\r\n", self.key);
        }
        request += "\r\n";
        request += body;
        stream.get_mut().write_all(request.as_bytes())?;
        // A connection that had an error is not used again.
        self.stream = Some(stream);
        Ok(())
    }

    pub fn finish(&mut self) -> io::Result<(u16, String)> {
        let mut stream = self.stream.take().ok_or(io::ErrorKind::NotConnected)?;
        let answer = read(&mut stream)?;
        self.stream = Some(stream);
        Ok(answer)
    }
}

fn line(from: &mut impl BufRead) -> io::Result<String> {
    let mut line = String::new();
    if from.read_line(&mut line)? == 0 {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(line.trim_end().to_ascii_lowercase())
}

fn read(from: &mut impl BufRead) -> io::Result<(u16, String)> {
    let status = line(from)?.split(' ').nth(1).and_then(|s| s.parse().ok());
    let status = status.ok_or_else(|| odd("no status"))?;
    let (mut length, mut chunked) = (0, false);
    loop {
        let head = line(from)?;
        match head.split_once(':') {
            Some(("content-length", n)) => length = n.trim().parse().map_err(|_| odd("no length"))?,
            Some(("transfer-encoding", how)) => chunked = how.trim() == "chunked",
            Some(_) => {}
            None => break,
        }
    }
    let mut body = vec![0; length];
    from.read_exact(&mut body)?;
    while chunked {
        let size = usize::from_str_radix(&line(from)?, 16).map_err(|_| odd("no size of a part"))?;
        let start = body.len();
        body.resize(start + size, 0);
        from.read_exact(&mut body[start..])?;
        line(from)?;
        chunked = size > 0;
    }
    Ok((status, String::from_utf8(body).map_err(|_| odd("no text"))?))
}
