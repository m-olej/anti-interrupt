CREATE TABLE room_active_state (
  room_id            text PRIMARY KEY,
  speaker_state_json text   -- A4 corrected design: speaker_id, noise_threshold_db and inverse_gain_db
                            -- in one atomic JSON cell (auditor.SpeakerState)
);

CREATE TABLE room_active_state_naive (
  room_id            text PRIMARY KEY,  -- A4 demo only: the same state in separate cells,
  speaker_id         text,              -- to show torn rows under forced timestamp collisions
  noise_threshold_db double,
  inverse_gain_db    double
);
