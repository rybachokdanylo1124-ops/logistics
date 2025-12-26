# Використовуємо офіційний легкий образ Nginx
FROM nginx:alpine

# Копіюємо нашу веб-сторінку в стандартну папку Nginx
COPY public /usr/share/nginx/html

# Відкриваємо порт 80 (стандартний для веб)
EXPOSE 80

# Запускаємо Nginx
CMD ["nginx", "-g", "daemon off;"]