#!/bin/bash
set -e
cd streams-app
mvn -B package
docker build -t rta-streams-app:local .
