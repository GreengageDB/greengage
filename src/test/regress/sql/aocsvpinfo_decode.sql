-- aocsvpinfo_decode validates the stored vpinfo varlena against its
-- declared entry count.

-- a header claiming entries the varlena does not hold is rejected
SELECT aocsvpinfo_decode('\x000000001000000000000000'::bytea, 4, 0);
SELECT aocsvpinfo_decode('\x00000000c0c62d000000000000000000'::bytea, 2000000, 0);

-- a well-formed vpinfo decodes normally
SELECT aocsvpinfo_decode(decode('00000000010000000000000005000000000000000a00000000000000', 'hex'), 0, 0);
SELECT aocsvpinfo_decode(decode('00000000010000000000000005000000000000000a00000000000000', 'hex'), 0, 1);
