# init_db.py
from database import engine, Base
from models import User
from auth import get_password_hash

# Создаём таблицы
Base.metadata.create_all(bind=engine)

# Добавляем тестового пользователя: admin / admin123
from sqlalchemy.orm import Session
session = Session(bind=engine)

# Проверяем, не существует ли уже
existing = session.query(User).filter(User.username == "admin").first()
if not existing:
    admin_user = User(
        username="admin",
        hashed_password=get_password_hash("admin123")
    )
    session.add(admin_user)
    session.commit()
    print("✅ Создан пользователь: admin / admin123")
else:
    print("ℹ️ Пользователь 'admin' уже существует")

session.close()