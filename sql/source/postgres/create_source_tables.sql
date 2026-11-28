DROP TABLE IF EXISTS patients;
DROP TABLE IF EXISTS doctors;
DROP TABLE IF EXISTS hospitals;

CREATE TABLE hospitals (
    hospital_id     SERIAL PRIMARY KEY,
    hospital_name   VARCHAR(150) NOT NULL,
    city            VARCHAR(100),
    state           VARCHAR(50),
    hospital_type   VARCHAR(50),
    bed_count       INT,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE doctors (
    doctor_id       SERIAL PRIMARY KEY,
    first_name      VARCHAR(100) NOT NULL,
    last_name       VARCHAR(100) NOT NULL,
    specialty       VARCHAR(100),
    hospital_id     INT REFERENCES hospitals (hospital_id),
    phone_number    VARCHAR(20),
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE patients (
    patient_id              SERIAL PRIMARY KEY,
    first_name              VARCHAR(100) NOT NULL,
    last_name               VARCHAR(100) NOT NULL,
    date_of_birth            DATE,
    gender                   VARCHAR(10),
    city                     VARCHAR(100),
    state                    VARCHAR(50),
    registered_hospital_id   INT REFERENCES hospitals (hospital_id),
    insurance_provider_id    INT,

    created_at               TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at               TIMESTAMP NOT NULL DEFAULT NOW()
);

WITH generated AS (
    SELECT
        gs,
        (ARRAY['Austin','Dallas','Houston','San Antonio','Fort Worth','Phoenix','Denver',
               'Seattle','Portland','Chicago','Atlanta','Miami','Orlando','Charlotte',
               'Nashville','Columbus','Indianapolis','Sacramento','San Diego','Boston',
               'Philadelphia','Baltimore','Minneapolis','Kansas City','Las Vegas']
        )[1 + (gs % 25)] AS city,
        (ARRAY['TX','TX','TX','TX','TX','AZ','CO','WA','OR','IL','GA','FL','FL','NC','TN',
               'OH','IN','CA','CA','MA','PA','MD','MN','MO','NV']
        )[1 + (gs % 25)] AS state,
        (ARRAY['General','Specialty','Teaching','Community','Regional'])[1 + (gs % 5)] AS hospital_type,
        (ARRAY['General Hospital','Medical Center','Regional Hospital','Community Hospital',
               'Health Center','Care Center','Memorial Hospital']
        )[1 + (gs % 7)] AS name_suffix
    FROM generate_series(0, 49) AS gs
)
INSERT INTO hospitals (hospital_name, city, state, hospital_type, bed_count)
SELECT city || ' ' || name_suffix, city, state, hospital_type, 80 + floor(random() * 420)::int
FROM generated;

INSERT INTO doctors (first_name, last_name, specialty, hospital_id, phone_number)
SELECT
    (ARRAY['James','Mary','Robert','Patricia','John','Jennifer','Michael','Linda','David',
           'Elizabeth','William','Barbara','Richard','Susan','Joseph','Jessica','Thomas',
           'Sarah','Charles','Karen']
    )[1 + ((h.hospital_id * 10 + n) % 20)],
    (ARRAY['Smith','Johnson','Williams','Brown','Jones','Garcia','Miller','Davis','Rodriguez',
           'Martinez','Hernandez','Lopez','Gonzalez','Wilson','Anderson','Thomas','Taylor',
           'Moore','Jackson','Martin']
    )[1 + ((h.hospital_id * 13 + n * 3) % 20)],
    (ARRAY['Cardiology','Pediatrics','Orthopedics','Neurology','Oncology','General Medicine',
           'Endocrinology','Dermatology','Psychiatry','Radiology','Emergency Medicine',
           'Gastroenterology']
    )[1 + ((h.hospital_id + n) % 12)],
    h.hospital_id,
    '555-' || lpad(((h.hospital_id - 1) * 10 + n)::text, 4, '0')
FROM hospitals h
CROSS JOIN generate_series(1, 10) AS n;

INSERT INTO patients (first_name, last_name, date_of_birth, gender, city, state, registered_hospital_id, insurance_provider_id)
SELECT
    (ARRAY['James','Mary','Robert','Patricia','John','Jennifer','Michael','Linda','David',
           'Elizabeth','William','Barbara','Richard','Susan','Joseph','Jessica','Thomas',
           'Sarah','Charles','Karen']
    )[1 + ((h.hospital_id * 100 + n) % 20)],
    (ARRAY['Smith','Johnson','Williams','Brown','Jones','Garcia','Miller','Davis','Rodriguez',
           'Martinez','Hernandez','Lopez','Gonzalez','Wilson','Anderson','Thomas','Taylor',
           'Moore','Jackson','Martin']
    )[1 + ((h.hospital_id * 37 + n * 7) % 20)],
    DATE '1945-01-01' + floor(random() * 29200)::int,
    CASE WHEN (h.hospital_id + n) % 2 = 0 THEN 'M' ELSE 'F' END,
    h.city,
    h.state,
    h.hospital_id,
    1 + ((h.hospital_id * 3 + n) % 25)
FROM hospitals h
CROSS JOIN generate_series(1, 100) AS n;
