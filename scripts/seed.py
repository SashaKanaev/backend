import asyncio

from database import get_connection


# Reserve a separate range so repeated runs do not overwrite real listings.
async def seed():
    async with get_connection() as db, db.transaction():
        if await db.fetchval("""SELECT 1 FROM advertisements WHERE id BETWEEN 100001 AND 101000
               AND (name<>'k6 demo' OR is_closed) LIMIT 1"""):
            raise ValueError("Seed range occupied or closed")
        await db.execute("""INSERT INTO users (id,first_name,last_name) VALUES(100001,'k6','demo')
            ON CONFLICT DO NOTHING""")
        await db.execute("""INSERT INTO advertisements(id,seller_id,name,description,category,images_qty)
            SELECT n,100001,'k6 demo','load test',1,n%3 FROM generate_series(100001,101000) n
            ON CONFLICT DO NOTHING""")


if __name__ == "__main__":
    asyncio.run(seed())
