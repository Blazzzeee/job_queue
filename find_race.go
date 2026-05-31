package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
)

func FindRace(FILE_NAME string) {
	file, err := os.Open(FILE_NAME)
	if err != nil {
		panic(err)
	}
	defer file.Close()

	arr := make([]int, 1000)

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()

		x, err := strconv.Atoi(line)
		if err != nil {
			continue // skip invalid lines
		}

		if x >= 0 && x < len(arr) {
			arr[x]++
		}
	}

	if err := scanner.Err(); err != nil {
		panic(err)
	}

	for i, count := range arr {
		if count == 0 || count > 1 {
			fmt.Println(i, ":", count)
		}
	}
}
