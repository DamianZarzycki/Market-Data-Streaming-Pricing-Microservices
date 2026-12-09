FROM python:3.11-slim

WORKDIR /app

COPY server.py recording.json .

EXPOSE 8005

CMD ["python", "-u", "server.py"]
