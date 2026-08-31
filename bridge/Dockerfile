# Built with the REPO ROOT as context (see docker-compose.yml) so the static
# web/ page ships in the same image the bridge serves it from.
FROM node:22
WORKDIR /app
COPY bridge/package.json ./
RUN npm install --omit=dev
COPY bridge/src ./src
COPY web ./web
EXPOSE 8080
CMD ["node", "src/server.ts"]
