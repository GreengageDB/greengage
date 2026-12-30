/*-------------------------------------------------------------------------
 * arrowflight_interval.c
 *    Exact decimal interpretation of interval text received from Arrow.
 *
 * Use PostgreSQL's tokenizer and unit vocabulary.  Its ordinary interval
 * decoder uses double and rounds individual fields, so it cannot validate
 * precision on this input path.  Keep months, days and time separate, as core
 * does, and postpone the microsecond check until all time fields are summed.
 * Ordinary SQL interval input is unaffected.
 *-------------------------------------------------------------------------
 */
#include "arrowflight_internal.h"

#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/datetime.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/timestamp.h"

#include <ctype.h>

/* Numeric's on-disk dscale field is 14 bits (NUMERIC_DSCALE_MASK in numeric.c). */
#define AF_INTERVAL_DECIMAL_SCALE 16383

typedef struct AFExactInterval
{
	Datum		months;
	Datum		days;
	Datum		usecs;
	Datum		zero;
	MemoryContext context;
	MemoryContext scratch;
} AFExactInterval;

static void
af_interval_inexact(void)
{
	ereport(ERROR,
			(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
			 errmsg("Arrow interval text cannot be represented exactly")));
}

static Datum
af_interval_integer(int64 value)
{
	return DirectFunctionCall1(int8_numeric, Int64GetDatum(value));
}

static Datum
af_interval_trunc(Datum value)
{
	return DirectFunctionCall2(numeric_trunc, value, Int32GetDatum(0));
}

static Datum
af_interval_scale(Datum value, int64 scale)
{
	return DirectFunctionCall2(numeric_mul, value, af_interval_integer(scale));
}

static void
af_interval_add(AFExactInterval *state, Datum *target, Datum value)
{
	Datum		sum = DirectFunctionCall2(numeric_add, *target, value);
	MemoryContext previous = MemoryContextSwitchTo(state->context);
	Datum		copy = PointerGetDatum(DatumGetNumericCopy(sum));

	MemoryContextSwitchTo(previous);
	pfree(DatumGetPointer(*target));
	*target = copy;
}

static bool
af_interval_equal(Datum left, Datum right)
{
	return cmp_numerics(DatumGetNumeric(left), DatumGetNumeric(right)) == 0;
}

static int64
af_interval_result_integer(Datum value, int64 minimum, int64 maximum)
{
	if (cmp_numerics(DatumGetNumeric(value), DatumGetNumeric(af_interval_integer(minimum))) < 0 ||
		cmp_numerics(DatumGetNumeric(value), DatumGetNumeric(af_interval_integer(maximum))) > 0)
		ereport(ERROR,
				(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
				 errmsg("Arrow interval text is out of range")));
	return DatumGetInt64(DirectFunctionCall1(numeric_int8, value));
}

/*
 * Read a decimal without passing through floating point.  ISO's exponent form
 * is accepted, too.  Normalize zeros before imposing the arithmetic bound, so
 * arbitrarily padded exact inputs do not lose precision or consume a large
 * Numeric.  Both core interval decoders limit individual integral fields to
 * signed int; the final time accumulation may, of course, be much larger.
 */
static int
af_interval_number(const char **position, bool exponent, Datum *result)
{
	const char *start = *position;
	const char *p = start;
	const char *digits;
	const char *end;
	int64		ndigits = 0;
	int64		fraction = 0;
	int64		first = -1;
	int64		last = -1;
	int64		power = 0;
	bool		negative = false;
	bool		dot = false;
	bool		any = false;
	char	   *buffer;
	int			length = 0;
	int64		index;
	Datum		integral;

	if (*p == '-' || *p == '+')
	{
		negative = *p == '-';
		p++;
	}
	digits = p;
	while (isdigit((unsigned char) *p) || (!dot && *p == '.'))
	{
		if (((p - start) & 1023) == 0)
			CHECK_FOR_INTERRUPTS();
		if (*p == '.')
			dot = true;
		else
		{
			any = true;
			if (*p != '0')
			{
				if (first < 0)
					first = ndigits;
				last = ndigits;
			}
			ndigits++;
			if (dot)
				fraction++;
		}
		p++;
	}
	end = p;
	if (!any || (!exponent && dot && fraction == 0))
		return DTERR_BAD_FORMAT;
	if (exponent && (*p == 'e' || *p == 'E'))
	{
		bool		minus;

		p++;
		minus = *p == '-';
		if (*p == '+' || *p == '-')
			p++;
		if (!isdigit((unsigned char) *p))
			return DTERR_BAD_FORMAT;
		while (isdigit((unsigned char) *p))
		{
			if (((p - start) & 1023) == 0)
				CHECK_FOR_INTERRUPTS();
			/* Beyond twice the maximum input length no mantissa can offset it. */
			power = Min(power * 10 + (*p - '0'), (int64) PG_INT32_MAX * 2);
			p++;
		}
		if (minus)
			power = -power;
	}
	*position = p;
	if (first < 0)
	{
		*result = af_interval_integer(0);
		return 0;
	}
	power += ndigits - last - 1 - fraction;
	if (power < -AF_INTERVAL_DECIMAL_SCALE)
		ereport(ERROR,
				(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
				 errmsg("Arrow interval text exceeds the exact decimal precision limit"),
				 errdetail("At most %d significant fractional decimal places are supported.",
						   AF_INTERVAL_DECIMAL_SCALE)));
	if (last - first + 1 + power > 10)
		return DTERR_FIELD_OVERFLOW;
	buffer = palloc(last - first + 65);
	if (negative)
		buffer[length++] = '-';
	index = 0;
	for (p = digits; p < end; p++)
	{
		if (((p - digits) & 1023) == 0)
			CHECK_FOR_INTERRUPTS();
		if (*p != '.')
		{
			if (index >= first && index <= last)
				buffer[length++] = *p;
			index++;
		}
	}
	snprintf(buffer + length, 63, "e" INT64_FORMAT, power);
	*result = DirectFunctionCall3(numeric_in, CStringGetDatum(buffer),
								  ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1));
	integral = exponent ? *result : af_interval_trunc(*result);
	if (cmp_numerics(DatumGetNumeric(integral), DatumGetNumeric(af_interval_integer(PG_INT32_MIN))) < 0 ||
		cmp_numerics(DatumGetNumeric(integral), DatumGetNumeric(af_interval_integer(PG_INT32_MAX))) > 0)
		return DTERR_FIELD_OVERFLOW;
	return 0;
}

static void
af_interval_days(AFExactInterval *state, Datum value)
{
	Datum		whole = af_interval_trunc(value);
	Datum		fraction = DirectFunctionCall2(numeric_sub, value, whole);

	af_interval_add(state, &state->days, whole);
	af_interval_add(state, &state->usecs, af_interval_scale(fraction, USECS_PER_DAY));
}

static int
af_interval_unit(AFExactInterval *state, Datum value, int unit)
{
	Datum		whole;
	Datum		fraction;

	switch (unit)
	{
		case DTK_MICROSEC:
			af_interval_add(state, &state->usecs, value);
			return DTK_M(MICROSECOND);
		case DTK_MILLISEC:
			af_interval_add(state, &state->usecs, af_interval_scale(value, 1000));
			return DTK_M(MILLISECOND);
		case DTK_SECOND:
			af_interval_add(state, &state->usecs, af_interval_scale(value, USECS_PER_SEC));
			return af_interval_equal(value, af_interval_trunc(value)) ?
				DTK_M(SECOND) : DTK_ALL_SECS_M;
		case DTK_MINUTE:
			af_interval_add(state, &state->usecs, af_interval_scale(value, USECS_PER_MINUTE));
			return DTK_M(MINUTE);
		case DTK_HOUR:
			af_interval_add(state, &state->usecs, af_interval_scale(value, USECS_PER_HOUR));
			return DTK_M(HOUR);
		case DTK_DAY:
			af_interval_days(state, value);
			return DTK_M(DAY);
		case DTK_WEEK:
			af_interval_days(state, af_interval_scale(value, 7));
			return DTK_M(WEEK);
		case DTK_MONTH:
			whole = af_interval_trunc(value);
			fraction = DirectFunctionCall2(numeric_sub, value, whole);
			af_interval_add(state, &state->months, whole);
			af_interval_days(state, af_interval_scale(fraction, DAYS_PER_MONTH));
			return DTK_M(MONTH);
		case DTK_YEAR:
			af_interval_add(state, &state->months, af_interval_scale(value, 12));
			return DTK_M(YEAR);
		case DTK_DECADE:
			af_interval_add(state, &state->months, af_interval_scale(value, 120));
			return DTK_M(DECADE);
		case DTK_CENTURY:
			af_interval_add(state, &state->months, af_interval_scale(value, 1200));
			return DTK_M(CENTURY);
		case DTK_MILLENNIUM:
			af_interval_add(state, &state->months, af_interval_scale(value, 12000));
			return DTK_M(MILLENNIUM);
		default:
			return 0;
	}
}

static int
af_interval_clock(AFExactInterval *state, const char *str, bool force_negative)
{
	const char *p = str;
	char	   *end;
	long		parts[3];
	Datum		fraction = state->zero;
	bool		negative = force_negative || *p == '-';
	bool		seconds = false;
	int			count = 2;
	int			error;
	int			i;

	if (*p == '-' || *p == '+')
		p++;
	/* Match DecodeTime's integer grammar, including omitted zero fields. */
	for (i = 0; i < 3; i++)
	{
		errno = 0;
		parts[i] = strtol(p, &end, 10);
		if (errno == ERANGE || parts[i] < 0 || parts[i] > PG_INT32_MAX)
			return DTERR_FIELD_OVERFLOW;
		p = end;
		if (i == 0)
		{
			if (*p != ':')
				return DTERR_BAD_FORMAT;
			p++;
			continue;
		}
		if (i == 1 && *p == ':')
		{
			count = 3;
			seconds = true;
			p++;
			continue;
		}
		if (*p == '.')
		{
			seconds = true;
			error = af_interval_number(&p, false, &fraction);
			if (error)
				return error;
		}
		if (*p != '\0')
			return DTERR_BAD_FORMAT;
		break;
	}
	for (i = 0; i < count; i++)
	{
		int			unit = seconds ? DTK_SECOND + count - 1 - i : DTK_HOUR - i;
		int64		limit = unit == DTK_HOUR ? PG_INT32_MAX : unit == DTK_MINUTE ? 59 : 60;
		Datum		value = af_interval_integer(parts[i]);

		if (parts[i] > limit)
			return DTERR_FIELD_OVERFLOW;
		if (i == count - 1)
			value = DirectFunctionCall2(numeric_add, value, fraction);
		if (negative)
			value = DirectFunctionCall1(numeric_uminus, value);
		(void) af_interval_unit(state, value, unit);
	}
	return 0;
}

static int
af_interval_fields(AFExactInterval *state, char **fields, int *types, int count)
{
	int			unit = DTK_SECOND;
	int			mask = 0;
	int			i;
	bool		ago = false;
	bool		force_negative = IntervalStyle == INTSTYLE_SQL_STANDARD && fields[0][0] == '-';

	for (i = 1; i < count; i++)
		if (fields[i][0] == '-' || fields[i][0] == '+')
			force_negative = false;
	for (i = count - 1; i >= 0; i--)
	{
		const char *p = fields[i];
		Datum		value;
		int			fieldmask = 0;
		int			error;

		MemoryContextReset(state->scratch);
		if (types[i] == DTK_STRING || types[i] == DTK_SPECIAL)
		{
			int			type = DecodeUnits(i, fields[i], &unit);

			if (type == IGNORE_DTF)
			{
				unit = DTK_SECOND;
				continue;
			}
			if (type == AGO)
				ago = true;
			else if (type != UNITS)
				return DTERR_BAD_FORMAT;
			continue;
		}
		if (types[i] == DTK_TIME || (types[i] == DTK_TZ && strchr(p, ':') != NULL))
		{
			error = af_interval_clock(state, p, force_negative);
			if (error)
				return error;
			unit = DTK_DAY;
			fieldmask = DTK_TIME_M;
		}
		else if (types[i] == DTK_NUMBER || types[i] == DTK_DATE || types[i] == DTK_TZ)
		{
			error = af_interval_number(&p, false, &value);
			if (error)
				return error;
			if (*p == '-')
			{
				Datum		months;
				char	   *end;
				long		month;

				if (strchr(fields[i], '.') != NULL)
					return DTERR_BAD_FORMAT;
				p++;
				errno = 0;
				month = strtol(p, &end, 10);
				if (errno == ERANGE || month < 0 || month >= MONTHS_PER_YEAR)
					return DTERR_FIELD_OVERFLOW;
				p = end;
				months = af_interval_integer(month);
				if (fields[i][0] == '-')
					months = DirectFunctionCall1(numeric_uminus, months);
				value = DirectFunctionCall2(numeric_add, af_interval_scale(value, 12), months);
				unit = DTK_MONTH;
			}
			if (*p != '\0')
				return DTERR_BAD_FORMAT;
			if (force_negative && cmp_numerics(DatumGetNumeric(value), DatumGetNumeric(state->zero)) > 0)
				value = DirectFunctionCall1(numeric_uminus, value);
			fieldmask = af_interval_unit(state, value, unit);
			if (fieldmask == 0)
				return DTERR_BAD_FORMAT;
			if (unit == DTK_HOUR)
				unit = DTK_DAY;
		}
		else
			return DTERR_BAD_FORMAT;
		if (mask & fieldmask)
			return DTERR_BAD_FORMAT;
		mask |= fieldmask;
	}
	if (mask == 0)
		return DTERR_BAD_FORMAT;
	if (ago)
	{
		af_interval_add(state, &state->months, af_interval_scale(state->months, -2));
		af_interval_add(state, &state->days, af_interval_scale(state->days, -2));
		af_interval_add(state, &state->usecs, af_interval_scale(state->usecs, -2));
	}
	return 0;
}

/* ISO designators and basic/extended alternatives use the same exact units. */
static int
af_interval_iso(AFExactInterval *state, const char *str)
{
	bool		datepart = true;
	bool		havefield = false;

	if (str[0] != 'P' || str[1] == '\0')
		return DTERR_BAD_FORMAT;
	str++;
	while (*str)
	{
		const char *start;
		Datum		value;
		int			error;
		char		suffix;
		int			unit;
		int			width;

		CHECK_FOR_INTERRUPTS();
		MemoryContextReset(state->scratch);
		if (*str == 'T')
		{
			datepart = false;
			havefield = false;
			str++;
			continue;
		}
		start = str;
		if (*str == '+')
			return DTERR_BAD_FORMAT;
		error = af_interval_number(&str, true, &value);
		if (error)
			return error;
		suffix = *str;
		if (suffix != '\0')
			str++;
		unit = datepart ?
			(suffix == 'Y' ? DTK_YEAR : suffix == 'M' ? DTK_MONTH :
			 suffix == 'W' ? DTK_WEEK : suffix == 'D' ? DTK_DAY : 0) :
			(suffix == 'H' ? DTK_HOUR : suffix == 'M' ? DTK_MINUTE :
			 suffix == 'S' ? DTK_SECOND : 0);
		if (unit != 0)
		{
			(void) af_interval_unit(state, value, unit);
			havefield = true;
			continue;
		}
		if (havefield || (datepart ? (suffix != '-' && suffix != 'T' && suffix != '\0') :
						  (suffix != ':' && suffix != '\0')))
			return DTERR_BAD_FORMAT;
		/* Only widths 6 and 8 distinguish the basic ISO forms. */
		if (*start == '-')
			start++;
		for (width = 0; width <= 8 && isdigit((unsigned char) start[width]); width++)
			;
		if ((datepart && width == 8 && (suffix == 'T' || suffix == '\0')) ||
			(!datepart && width == 6 && suffix == '\0'))
		{
			Datum		whole = af_interval_trunc(value);
			int64		packed = DatumGetInt64(DirectFunctionCall1(numeric_int8, whole));
			Datum		fraction = DirectFunctionCall2(numeric_sub, value, whole);

			(void) af_interval_unit(state, af_interval_integer(packed / 10000),
									datepart ? DTK_YEAR : DTK_HOUR);
			(void) af_interval_unit(state, af_interval_integer((packed / 100) % 100),
									datepart ? DTK_MONTH : DTK_MINUTE);
			(void) af_interval_unit(state, DirectFunctionCall2(numeric_add,
															   af_interval_integer(packed % 100), fraction),
									datepart ? DTK_DAY : DTK_SECOND);
			if (suffix == '\0')
				return 0;
			datepart = false;
			continue;
		}
		unit = datepart ? DTK_YEAR : DTK_HOUR;
		(void) af_interval_unit(state, value, unit);
		if (suffix == '\0')
			return 0;
		if (suffix == 'T')
		{
			datepart = false;
			continue;
		}
		/* The remaining two fields of the extended alternative format. */
		for (int field = 0; field < 2; field++)
		{
			if (*str == '+')
				return DTERR_BAD_FORMAT;
			error = af_interval_number(&str, true, &value);
			if (error)
				return error;
			unit = datepart ? (field == 0 ? DTK_MONTH : DTK_DAY) :
				(field == 0 ? DTK_MINUTE : DTK_SECOND);
			(void) af_interval_unit(state, value, unit);
			if (*str == '\0')
				return 0;
			if (datepart && *str == 'T')
			{
				datepart = false;
				break;
			}
			if (field == 1 || *str != (datepart ? '-' : ':'))
				return DTERR_BAD_FORMAT;
			str++;
		}
	}
	return 0;
}

/*
 * For the common postgres output form, core can already prove the result is
 * exact: integral calendar fields and at most one clock with <= 6 fractional
 * digits. Limit each digit run to six as well, so even an hours field cannot
 * overflow core's int64 microsecond calculation. DecodeInterval still checks
 * the syntax, field ranges, duplicate units and IntervalStyle sign rules.
 */
static bool
af_interval_core_exact(char **fields, int *types, int count)
{
	int			i;

	for (i = 0; i < count; i++)
	{
		const char *p = fields[i];
		bool		clock = types[i] == DTK_TIME ||
		(types[i] == DTK_TZ && strchr(p, ':') != NULL);
		unsigned int digits = 0;
		int			unit;

		if (clock ? i != count - 1 : (types[i] != DTK_NUMBER && types[i] != DTK_TZ))
			return false;
		if (*p == '-' || *p == '+')
			p++;
		for (; *p; p++)
		{
			if (*p >= '0' && *p <= '9')
			{
				if (++digits > 6)
					return false;
			}
			else if (clock && (*p == ':' || *p == '.'))
				digits = 0;
			else
				return false;
		}
		if (clock)
			return true;
		i++;
		if (i >= count || types[i] != DTK_STRING ||
			DecodeUnits(i, fields[i], &unit) != UNITS ||
			(unit != DTK_YEAR && unit != DTK_MONTH && unit != DTK_DAY))
			return false;
	}
	return count != 0;
}

Datum
af_input_interval_text_exact(const char *data, int32 len)
{
	MemoryContext caller = CurrentMemoryContext;
	MemoryContext context;
	Interval   *result = palloc(sizeof(*result));
	char	   *text = pnstrdup(data, len);
	char	   *fields[MAXDATEFIELDS];
	int			types[MAXDATEFIELDS];
	char		workbuf[256];	/* same tokenizer limit as interval_in */
	int			count = 0;

	if (text[0] != 'P')
	{
		int			error = ParseDateTime(text, workbuf, sizeof(workbuf), fields,
										  types, MAXDATEFIELDS, &count);

		if (error || count == 0)
			DateTimeParseError(error ? error : DTERR_BAD_FORMAT, text, "interval");
		if (af_interval_core_exact(fields, types, count))
		{
			struct pg_tm tm;
			fsec_t		fsec;
			int			dtype;

			error = DecodeInterval(fields, types, count, INTERVAL_FULL_RANGE,
								   &dtype, &tm, &fsec);
			if (error == 0 && tm2interval(&tm, fsec, result) != 0)
				error = DTERR_FIELD_OVERFLOW;
			if (error)
				DateTimeParseError(error == DTERR_FIELD_OVERFLOW ? DTERR_INTERVAL_OVERFLOW : error,
								   text, "interval");
			pfree(text);
			return IntervalPGetDatum(result);
		}
	}

	context = AllocSetContextCreate(caller, "Exact Arrow interval", ALLOCSET_SMALL_SIZES);
	PG_TRY();
	{
		AFExactInterval state;
		int			error;

		MemoryContextSwitchTo(context);
		state.context = context;
		state.scratch = AllocSetContextCreate(context, "Exact Arrow interval field",
											  ALLOCSET_SMALL_SIZES);
		state.zero = af_interval_integer(0);
		state.months = af_interval_integer(0);
		state.days = af_interval_integer(0);
		state.usecs = af_interval_integer(0);
		MemoryContextSwitchTo(state.scratch);
		/* Retain untyped text -> interval -> declared typmod interpretation. */
		if (text[0] == 'P')
			error = af_interval_iso(&state, text);
		else
			error = af_interval_fields(&state, fields, types, count);
		if (error != 0)
			DateTimeParseError(error == DTERR_FIELD_OVERFLOW ? DTERR_INTERVAL_OVERFLOW : error,
							   text, "interval");
		if (!af_interval_equal(state.months, af_interval_trunc(state.months)) ||
			!af_interval_equal(state.usecs, af_interval_trunc(state.usecs)))
			af_interval_inexact();
		result->month = (int32) af_interval_result_integer(state.months, PG_INT32_MIN, PG_INT32_MAX);
		result->day = (int32) af_interval_result_integer(state.days, PG_INT32_MIN, PG_INT32_MAX);
		result->time = af_interval_result_integer(state.usecs, PG_INT64_MIN, PG_INT64_MAX);
		MemoryContextSwitchTo(caller);
		MemoryContextDelete(context);
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(caller);
		MemoryContextDelete(context);
		PG_RE_THROW();
	}
	PG_END_TRY();
	pfree(text);
	return IntervalPGetDatum(result);
}
