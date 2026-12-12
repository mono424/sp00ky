-- ##################################################################
-- SCOPES & AUTHENTICATION
-- ##################################################################

DEFINE ACCESS account ON DATABASE TYPE RECORD
  SIGNUP ( CREATE user SET username = $username, password = crypto::argon2::generate($password) )
  SIGNIN ( SELECT * FROM user WHERE username = $username AND crypto::argon2::compare(password, $password) )
  DURATION FOR TOKEN 15m, FOR SESSION 30d
;

-- ##################################################################
-- USER TABLE
-- ##################################################################

DEFINE TABLE user SCHEMAFULL
PERMISSIONS
  FOR update, delete WHERE $access = "account" AND id = $auth.id
  FOR create, select FULL;

DEFINE FIELD username ON TABLE user TYPE string
ASSERT $value != NONE AND string::len($value) > 3
PERMISSIONS
    FOR select FULL
    FOR create WHERE true
    FOR update WHERE $access = "account" AND id = $auth.id;

DEFINE INDEX unique_username ON TABLE user FIELDS username UNIQUE;

DEFINE FIELD password ON TABLE user TYPE string
ASSERT $value != NONE AND string::len($value) > 0
PERMISSIONS
    FOR select WHERE false
    FOR create WHERE true
    FOR update WHERE $access = "account" AND id = $auth.id;

DEFINE FIELD created_at ON TABLE user TYPE datetime
VALUE time::now()
PERMISSIONS
    FOR select WHERE false
    FOR create WHERE true
    FOR update WHERE $access = "account" AND id = $auth.id;

DEFINE FIELD profile_picture ON TABLE user TYPE option<string>
PERMISSIONS
    FOR select FULL
    FOR create, update WHERE $access = "account" AND id = $auth.id;

-- ##################################################################
-- NOTE TABLE (a starter table: rename it or replace it with your own)
-- ##################################################################

-- Everyone sees every note, live; only its author may change it. For private
-- data, narrow `select` too (e.g. `FOR select WHERE author = $auth.id`).
-- The app sets `author` to the signed-in user's id when it creates a note.
DEFINE TABLE note SCHEMAFULL
PERMISSIONS
  FOR select FULL
  FOR create, update, delete WHERE $access = "account" AND author = $auth.id;

DEFINE FIELD text ON TABLE note TYPE string
ASSERT string::len($value) > 0 AND string::len($value) <= 500;

DEFINE FIELD author ON TABLE note TYPE record<user>;

DEFINE FIELD created_at ON TABLE note TYPE datetime DEFAULT time::now();

DEFINE INDEX note_created_at ON TABLE note FIELDS created_at;
