FROM node:22-bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-aiohttp && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY index.html simulation.cjs server.py ./
USER node
CMD ["python3","server.py"]
