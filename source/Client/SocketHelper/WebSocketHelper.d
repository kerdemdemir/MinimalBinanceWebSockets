module Client.SocketHelper.WebSocketHelper;

enum WebSocketType
{
    Trade = "Trade",
    Depth = "Depth",
    User = "User",
    All = "All",
}

interface WebSocketHelper 
{
    void Close();
    void Connect(string exchangepair, WebSocketType socketType);
    string Recieve(string exchangepair, WebSocketType socketType);
    void Start();
    bool IsError();
    size_t GetMemorySize();
    
}
