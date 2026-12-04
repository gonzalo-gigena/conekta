## Running the program

Requires Docker with Compose.

1. From the repo root, build and start everything:
   ```sh
   docker compose up --build
   ```
2. Check the server is up:
   ```sh
   curl localhost:3000/health
   ```