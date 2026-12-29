// A seeder built on anacrolix/torrent, the library under TorrServer and many Go clients, so the
// server is also tested against an implementation other than libtorrent.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

func main() {
	file := flag.String("torrent", "", "the .torrent file")
	dir := flag.String("dir", "", "directory holding the content")
	port := flag.Int("port", 0, "port to listen on")
	encrypted := flag.Bool("require-encryption", false, "refuse plaintext peers")
	utpOnly := flag.Bool("utp", false, "speak uTP only (through libutp, uTorrent's own code)")
	flag.Parse()

	config := torrent.NewDefaultClientConfig()
	config.Seed = true
	config.ListenPort = *port
	config.NoDHT = true
	config.DisableUTP = !*utpOnly
	config.DisableTCP = *utpOnly
	config.DisableIPv6 = true
	config.NoDefaultPortForwarding = true
	config.DisableTrackers = true
	config.HeaderObfuscationPolicy.RequirePreferred = *encrypted
	config.HeaderObfuscationPolicy.Preferred = *encrypted
	completion := storage.NewMapPieceCompletion()
	config.DefaultStorage = storage.NewFileWithCompletion(*dir, completion)

	client, err := torrent.NewClient(config)
	if err != nil {
		log.Fatal(err)
	}
	info, err := metainfo.LoadFromFile(*file)
	if err != nil {
		log.Fatal(err)
	}
	seeded, err := client.AddTorrent(info)
	if err != nil {
		log.Fatal(err)
	}
	<-seeded.GotInfo()
	seeded.VerifyData()
	if missing := seeded.BytesMissing(); missing != 0 {
		log.Fatalf("content incomplete: %d bytes missing", missing)
	}
	fmt.Println("ready")
	os.Stdout.Sync()
	select {}
}
