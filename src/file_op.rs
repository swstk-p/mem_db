use tokio::{
    fs::File, io::{AsyncReadExt, AsyncWriteExt}
};

pub struct FileReadInfo{
    pub result: String,
    pub bytes: usize
}

pub async fn write_file(mut file:File, buf: String) -> Result<(), String>{
    match file.write_all(&buf.as_bytes()).await{
        Ok(s) => Ok(s),
        Err(e) => Err(e.to_string())
    }
}

pub async fn read_file(mut file:File) -> Result<FileReadInfo, String>{
    let mut buf:String = String::new();
    match file.read_to_string(&mut buf).await{
        Ok(s) => {
            Ok(FileReadInfo{result: buf, bytes: s})
        },
        Err(e) => Err(format!("Unable to read to string due to error: {}", e))
    }
}

