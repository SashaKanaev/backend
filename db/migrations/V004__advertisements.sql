ALTER TABLE items RENAME TO advertisements;
CREATE VIEW items AS SELECT * FROM advertisements;
CREATE INDEX published_cleanup ON outbox(published_at) WHERE published_at IS NOT NULL;
CREATE INDEX processed_cleanup ON processed_events(processed_at);
