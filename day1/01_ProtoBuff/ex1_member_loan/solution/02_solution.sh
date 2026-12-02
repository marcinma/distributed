#!/bin/bash
docker run --rm -v "$PWD":/app -w /app maven:3-eclipse-temurin-25-noble java -cp "target/library-proto-model-1.0.jar:target/lib/*" com.example.library.LoanDemo