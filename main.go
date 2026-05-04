package main

import (
	"fmt"
	"net/http"
	"sync"
	"time"
)

func worker(id int, jobs <-chan string, results chan<- string, wg *sync.WaitGroup) {
	defer wg.Done()

	client := http.Client{Timeout: 3 * time.Second}

	for site := range jobs {
		resp, err := client.Head(site)
		if err != nil {
			results <- fmt.Sprintf("[Воркер %d] %s упал (%v)", id, site, err)
			continue
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			results <- fmt.Sprintf("[Воркер %d] %s жив!", id, site)
		} else {
			results <- fmt.Sprintf("[Воркер %d] %s статус: %d", id, site, resp.StatusCode)
		}
	}
}

func main() {
	// Список подопытных
	urls := []string{
		"https://google.com", "https://yandex.ru", "https://github.com",
		"https://golang.org", "https://stackoverflow.com", "https://habr.com",
		"https://youtube.com", "https://reddit.com", "https://wikipedia.org",
	}

	jobs := make(chan string, len(urls))
	results := make(chan string, len(urls))
	var wg sync.WaitGroup

	for w := 1; w <= 3; w++ {
		wg.Add(1)
		go worker(w, jobs, results, &wg)
	}

	for _, url := range urls {
		jobs <- url
	}

	close(jobs)

	go func() {
		wg.Wait()
		close(results)
	}()

	for res := range results {
		fmt.Println(res)
	}
}
