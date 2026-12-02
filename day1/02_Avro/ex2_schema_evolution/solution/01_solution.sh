#!/bin/bash
docker run --rm -v "$PWD":/app -v library-m2:/root/.m2 -w /app maven:3-eclipse-temurin-25-noble mvn -B package