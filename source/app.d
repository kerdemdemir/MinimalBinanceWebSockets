import std.stdio;
import std.json;
import core.thread;
import core.time;
import std.functional : toDelegate;

// Minimal test - just test memory growth
void testFoo(ref JSONValue json)
{
    //writeln("Received: ", json.toString().length, " bytes");
}

void main()
{
    writeln("***** Minimal WebSocket Memory Test *****");
    writeln("Process ID: ", getpid());
    writeln("Initial memory check - press Enter when ready...");
    readln();
    
    try {
        // Import only what we need for the test
        import Client.ClientHelper.BinanceHelper;
        import Currencies.CurrencyIniter;
        
        auto helper = new BinanceHelper();
        
        auto allCurrencyNames = ["bnt", "gmx", "rsr", "ethfi", "fun", "ogn", "dusk", "gns", "powr", "newt", 
                               "waxp", "auction", "mito", "voxel", "skl", "ton", "forth", "nmr", "comp", "bome",
                               "near", "init", "bmt", "mln", "tru", "bnb", "ont", "1inch", "aca", "pundix",
                               "usdp", "baby", "axs", "perp", "bar", "cow", "lsk", "crv", "strax", "slp",
                               "xec", "id", "usdc", "quick", "sahara", "vic", "twt", "pyth", "zec", "cyber",
                               "ray", "band", "plume", "tfuel", "ygg", "arkm", "neiro", "tnsr", "wct", "uni",
                               "a", "cookie", "ctk", "metis", "api3", "ong", "scrt", "etc", "neo", "lrc",
                               "usd1", "gun", "vtho", "gas", "xvg", "idex", "ena", "tut", "bico", "op",
                               "holo", "open", "dogs", "hei", "wlfi", "aave", "parti", "awe", "paxg", "imx",
                               "ark", "c", "hifi", "cos", "atm", "lpt", "rlc", "arpa", "wbeth", "super",
                               "trump", "kernel", "ai", "lqty", "bnsol", "farm", "ankr", "iost", "tusd", "storj",
                               "iq", "dolo", "glmr", "epic", "rdnt", "1000cheems", "rez", "win", "tao", "hook",
                               "ilv", "ar", "gps", "zk", "wif", "soph", "pixel", "syn", "dia", "luna",
                               "ace", "chz", "dgb", "t", "yfi", "astr", "1mbabydoge", "woo", "ctsi", "vet", 
                               "dash", "c98", "arb", "jup", "tlm", "bifi", "io", "trb", "anime", "rose", "pond", 
                               "a2z", "hive", "dcr", "cati", "linea", "adx", "og", "osmo", "om", "icp", "shell",
                               "ondo", "tree", "omni", "bio", "chr", "flux", "pnut", "alpine", "juv", "theta", 
                               "zen", "orca", "doge", "rei", "mask", "fxs", "ldo", "bel", "ardr", "towns", "meme", 
                               "fis", "inj", "cvc", "flm", "bonk", "asr", "one", "broccoli714", "rpl", "algo", 
                               "prove", "hft", "gno", "xvs", "rad", "apt", "qkc", "alt", "slf", "me", "sei", 
                               "kmno", "celo", "w", "utk", "wan", "usual", "nfp", "pivx", "audio", "zro", "acx", 
                               "dodo", "df", "ghst", "rare", "s", "sxt", "mav", "lazio", "scr", "floki", "amp", 
                               "bat", "stx", "blur", "g", "mana", "axl", "eur", "1000sats", "agld", "syrup", 
                               "bigtime", "bananas31", "glm", "velodrome", "hbar", "steem", "portal", "eigen", 
                               "aevo", "icx", "render", "xrp", "coti", "era", "bake", "mubarak", "sto", "shib", 
                               "snx", "hmstr", "ada", "kava", "data", "sol", "rune", "dexe", "fil", "ntrn", "the", 
                               "btc", "mdt", "celr", "mtl", "lista", "bera", "usde", "movr", "fet", "rvn", "ordi", 
                               "sxp", "turbo", "xno", "nexo", "req", "sys", "qtum", "wbtc", "zil", "santos", "cvx", 
                               "layer", "pump", "qi", "gala", "eth", "huma", "ape", "1000cat", "kaito", "gtc", 
                               "iota", "cetus", "ava", "prom", "euri", "resolv", "cgpt", "bb", "ustc", "pyr", "jst", 
                               "tko", "mbox", "ftt", "stg", "tia", "fio", "bfusd", "xtz", "xlm", "ronin", "people", 
                               "d", "zrx", "high", "somi", "nxpc", "knc", "atom", "saga", "sun", "form", "pengu", 
                               "gmt", "sui", "ata", "link", "magic", "alice", "ckb", "mbl", "ksm", "manta", "dego", 
                               "pepe", "aeur", "qnt", "lumia", "joe", "hot", "dym", "alcx", "jasmy", "bch", "mkr", 
                               "edu", "act", "phb", "pol", "chess", "la", "grt", "tst", "cake", "porto", "home", 
                               "fida", "ltc", "aixbt", "sign", "beamx", "xusd", "cfx", "solv", "dent", "avax", 
                               "ssv", "sushi", "nil", "red", "city", "mina", "vana", "spell", "uma", "flow", "not", 
                               "sfp", "kaia", "hyper", "polyx", "jto", "dot", "trx", "achu", "lunc", "enj", "pendle", 
                               "strk", "dydx", "oxt", "vanry", "move", "kda", "wld", "xai", "haedal", "banana", 
                               "pha", "sc", "psg", "fdusd", "sand", "rif", "iotx", "egld", "spk", "virtual", "ens", 
                               "nkn", "acm"];


        // Use simple syntax without Currency dependencies
        helper.InitGlobalSocketHandler(12, allCurrencyNames);
        
        // Alternative: use CurrencyInitiliazer to get currency list
        auto initCurrencies = new CurrencyInitiliazer(1, allCurrencyNames);
        auto testCurrencies = initCurrencies.ChunkedExchangePairNames(0);
        
        writeln("Launching websockets for: ", allCurrencyNames);
        foreach (name; allCurrencyNames)
        {
            writeln("Launching socket for: ", name);
            auto testDelegate = toDelegate(&testFoo);
            helper.LaunchSocket(name, "usdt", WebSocketType.Depth, testDelegate);
            helper.LaunchSocket(name, "usdt", WebSocketType.Trade, testDelegate);    
        }
        
        writeln("Monitoring memory for 30 iterations...");
        auto testDelegate = toDelegate(&testFoo);
        for (int i = 0; i < 1000000; i++)
        {
            foreach (name; allCurrencyNames)
            {
                helper.KeepSocketAlive(name, "usdt", WebSocketType.Trade, testDelegate);
                helper.KeepSocketAlive(name, "usdt", WebSocketType.Depth, testDelegate);
            }
            
            auto memoryKB = helper.GetMemorySize()/1024;
            writeln("Iteration ", i+1, " - Memory: ", memoryKB, " KB");
            Thread.sleep(2000.msecs);
        }
        
        writeln("Test complete");
    }
    catch (Exception e)
    {
        writeln("Error: ", e.msg);
    }
}

// Add missing getpid function
extern(C) int getpid();