-- Roles used by the E2E harness. Authentication is trust, so only the role
-- needs to exist; the proxy still authenticates the client with SCRAM.
CREATE ROLE alice LOGIN SUPERUSER PASSWORD 'secret';
CREATE ROLE eve LOGIN PASSWORD 'pässwörd';
