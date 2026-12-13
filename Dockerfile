FROM node:22-slim
WORKDIR /app
# package*.json also picks up package-lock.json if you add one; install layer is cached until deps change
COPY package*.json ./
RUN npm install --omit=dev
COPY . .
ENV HOST=0.0.0.0
EXPOSE 8080
CMD ["npm", "start"]
