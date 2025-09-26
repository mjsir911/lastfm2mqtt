package main

import (
    "crypto/sha256"
    "encoding/json"
    "fmt"
    "os"
    "time"
	"github.com/sonjek/go-lastfm/lastfm"

    mqtt "github.com/eclipse/paho.mqtt.golang"
)

const (
	lastFMURL      = "https://ws.audioscrobbler.com/2.0/?method=user.getrecenttracks&user=nepyte&api_key=c995466c889a84f0b4a7d2a33f05a3db&format=json&limit=1"
	lastFMKey = "c995466c889a84f0b4a7d2a33f05a3db"
	lastFMSecret = "29a7174140f599cb9e7adebf0fbd289b"
	mqttBroker = "tcp://test.mosquitto.org:1883"
    pollingInterval = 30 * time.Second
)


type SimpleTrack struct {
    Track      string `json:"track"`
    Artist     string `json:"artist"`
    Album      string `json:"album"`
    MBID       string `json:"mbid"`
    Image      string `json:"image"`
}

type SimpleTrack2 struct {
    Track      string `json:"track"`
    Artist     string `json:"artist"`
    MBID       string `json:"mbid"`
    Image      string `json:"image"`
}

func transformTracks(resp lastfm.UserGetRecentTracks) []SimpleTrack {
    var results []SimpleTrack

    for _, t := range resp.Tracks {
        imageURL := ""
        for i := len(t.Images) - 1; i >= 0; i-- {
            if t.Images[i].Url != "" {
                imageURL = t.Images[i].Url
                break
            }
        }


        results = append(results, SimpleTrack{
            Track:      t.Name,
            Artist:     t.Artist.Name,
            Album:      t.Album.Name,
            MBID:       t.Mbid,
            Image:      imageURL,
        })
    }

    return results
}

func transformTracks2(resp lastfm.UserGetLovedTracks) []SimpleTrack2 {
    var results []SimpleTrack2

    for _, t := range resp.Tracks {
        imageURL := ""
        for i := len(t.Images) - 1; i >= 0; i-- {
            if t.Images[i].Url != "" {
                imageURL = t.Images[i].Url
                break
            }
        }


        results = append(results, SimpleTrack2{
            Track:      t.Name,
            Artist:     t.Artist.Name,
            MBID:       t.Mbid,
            Image:      imageURL,
        })
    }

    return results
}

func hashPayload(payload []byte) [32]byte {
    return sha256.Sum256(payload)
}

func publishToMQTT(mqttTopic string, client mqtt.Client, payload []byte) {
    token := client.Publish(mqttTopic, 0, false, payload)
    token.Wait()
    if err := token.Error(); err != nil {
        fmt.Println("MQTT publish error:", err)
    } else {
        fmt.Println("Published track to MQTT")
    }
}

func cron(ticker *time.Ticker, fn func()) {
	fn()
	for range ticker.C {
		fn()
	}
}

func checkAndPublishTrack(api *lastfm.Api, mqttClient mqtt.Client, lastHash *[32]byte) {
    // Fetch most recent track
    recent, err := api.User.GetRecentTracks(lastfm.P{"user": "nepyte", "limit": "1"})
    if err != nil {
        fmt.Println("Error fetching Last.fm data:", err)
        return
    }

    if len(recent.Tracks) == 0 {
        fmt.Println("No tracks found.")
        return
    }

    simple := transformTracks(recent)[0]

    // Marshal simplified data
    payload, err := json.Marshal(simple)
    if err != nil {
        fmt.Println("Error marshalling track:", err)
        return
    }

    // Deduplication
    hash := hashPayload(payload)
    if hash != *lastHash {
        publishToMQTT("lastfm/listening/nepyte", mqttClient, payload)
        *lastHash = hash
    } else {
        fmt.Println("No change in track — not publishing.")
    }
}

func checkAndPublishTrack2(api *lastfm.Api, mqttClient mqtt.Client, lastHash *[32]byte) {
    // Fetch most recent track
    recent, err := api.User.GetLovedTracks(lastfm.P{"user": "nepyte", "limit": "1"})
    if err != nil {
        fmt.Println("Error fetching Last.fm data:", err)
        return
    }

    if len(recent.Tracks) == 0 {
        fmt.Println("No tracks found.")
        return
    }

    simple := transformTracks2(recent)[0]

    // Marshal simplified data
    payload, err := json.Marshal(simple)
    if err != nil {
        fmt.Println("Error marshalling track:", err)
        return
    }

    // Deduplication
    hash := hashPayload(payload)
    if hash != *lastHash {
        publishToMQTT("lastfm/loved/nepyte", mqttClient, payload)
        *lastHash = hash
    } else {
        fmt.Println("No change in track — not publishing.")
    }
}


func main() {
    // MQTT client setup
    opts := mqtt.NewClientOptions().AddBroker(mqttBroker).SetClientID("lastfm_mqtt_publisher")
    mqttClient := mqtt.NewClient(opts)

    if token := mqttClient.Connect(); token.Wait() && token.Error() != nil {
        fmt.Println("MQTT connection error:", token.Error())
        os.Exit(1)
    }
    defer mqttClient.Disconnect(250)

    // Last.fm API client
    api := lastfm.New(lastFMKey, lastFMSecret)

    ticker := time.NewTicker(pollingInterval)
    ticker2 := time.NewTicker(pollingInterval)
	defer ticker.Stop()
	defer ticker2.Stop()

	var lastHash [32]byte
	var lastHash2 [32]byte

	go cron(ticker, func() {
		checkAndPublishTrack(api, mqttClient, &lastHash)
	})
	cron(ticker, func() {
		checkAndPublishTrack2(api, mqttClient, &lastHash2)
	})
}
