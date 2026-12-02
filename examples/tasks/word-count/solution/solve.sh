#!/bin/bash
wc -w < /app/data.txt | tr -d ' ' > /app/answer.txt
