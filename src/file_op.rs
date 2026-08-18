use tokio::{
    fs::File, io::{AsyncReadExt, AsyncWriteExt}
};

pub fn write_file(mut file:File, buf: String) -> impl Future<Output = Result<(), String>>{
    async move{
        match file.write_all(&buf.as_bytes()).await{
            Ok(s) => Ok(s),
            Err(e) => Err(e.to_string())
        }
    }
}

pub fn read_file(mut file:File) -> impl Future<Output = Result<String, String>>{
    async move{
        let mut buf:String = String::new();
        match file.read_to_string(&mut buf).await{
            Ok(_s) => Ok(buf),
            Err(e) => Err(format!("Unable to read to string due to erro: {}", e))
        }
    }
}

