/* Adversarial protocol fixtures: deliberately not a general SQL engine. */
#ifndef FLIGHTSQL_REVIEW_FIXTURES_H
#define FLIGHTSQL_REVIEW_FIXTURES_H

static std::string
ReviewCase(const std::string &query)
{
	const std::string prefix = "af_review_";
	auto start = query.find(prefix);
	if (start == std::string::npos)
		return "";
	start += prefix.size();
	auto end = start;
	while (end < query.size() &&
		   (std::isalnum(static_cast<unsigned char>(query[end])) || query[end] == '_'))
		++end;
	return query.substr(start, end - start);
}

static arrow::Result<std::shared_ptr<arrow::RecordBatch>>
ReviewBatch(const std::string &name)
{
	if (name.rfind("schema_reorder", 0) == 0 || name.rfind("schema_type_change", 0) == 0)
	{
		std::shared_ptr<arrow::Array> number, tag;
		if (name == "schema_type_change_last")
		{
			arrow::Int64Builder builder;
			ARROW_RETURN_NOT_OK(builder.Append(42));
			ARROW_RETURN_NOT_OK(builder.Finish(&number));
		}
		else
		{
			arrow::Int32Builder builder;
			ARROW_RETURN_NOT_OK(builder.Append(42));
			ARROW_RETURN_NOT_OK(builder.Finish(&number));
		}
		arrow::StringBuilder builder;
		ARROW_RETURN_NOT_OK(builder.Append("correct"));
		ARROW_RETURN_NOT_OK(builder.Finish(&tag));
		if (name == "schema_reorder_last")
			return arrow::RecordBatch::Make(arrow::schema({arrow::field("tag", tag->type()),
				arrow::field("value", number->type())}), 1, {tag, number});
		return arrow::RecordBatch::Make(arrow::schema({arrow::field("value", number->type()),
			arrow::field("tag", tag->type())}), 1, {number, tag});
	}
	std::shared_ptr<arrow::Array> values;
	if (name.rfind("interval_text_", 0) == 0)
	{
		/* Keep the wire value as UTF8: these must exercise normal FDW text input. */
		static const std::pair<const char *, const char *> cases[] = {
			{"zero", "0 seconds"},
			{"trailing_zeros", "1.000001000000000000000000000000 seconds"},
			{"negative", "-1.000001000000000000 seconds"},
			{"clock", "12:34:56.123456000000"},
			{"negative_clock", "-12:34:56.123456000000"},
			{"verbose", "@ 1 year 2 mons 3 days 04:05:06.123456 ago"},
			{"mixed_signs", "1 year -2 mons +3 days -04:05:06.123456"},
			{"sql", "1-2 3 04:05:06.123456"},
			{"iso", "P1Y2M3DT4H5M6.123456000000S"},
			{"iso_alternative", "P0001-02-03T04:05:06.123456"},
			{"iso_large", "PT2000000000.000001S"},
			{"iso_large_negative", "PT-2000000000.000001S"},
			{"iso_large_hours", "PT2000000000.000000005H"},
			{"int64_max", "PT2000000000H562047788H54.775807S"},
			{"int64_min", "PT-2000000000H-562047788H-54.775808S"},
			{"int64_precision4", "PT2000000000H562047788H54.7758S"},
			{"int64_precision4_negative", "PT-2000000000H-562047788H-54.7758S"},
			{"int64_above", "PT2000000000H562047788H54.775808S"},
			{"int64_below", "PT-2000000000H-562047788H-54.775809S"},
			{"canonical_day_clock", "999999 days 01:23:45.500001"},
			{"canonical_zero_tail", "999999 days 01:23:45.5000010000000"},
			{"canonical_zero_fraction", "999999 days 01:23:45.000000000000"},
			{"canonical_precision_loss", "999999 days 01:23:45.0000001"},
			{"hex_rejected", "PT0x1.8p0S"},
			{"fraction_day", "0.0000001 days"},
			{"fraction_day_long", "0.00000000125 days"},
			{"fraction_hour", "0.00000001 hours"},
			{"fraction_minute", "0.0000001 minutes"},
			{"fraction_week", "0.5 weeks"},
			{"fraction_month", "1.5 months"},
			{"fraction_year", "1.25 years"},
			{"day_and_time", "1.5 days"},
			{"combined_iso", "PT0.000000005M0.0000007S"},
			{"combined_pg", "0.000000005 minutes 0.0000007 seconds"},
			{"combined_negative", "PT-0.000000005M-0.0000007S"},
			{"combined_opposite_iso", "PT0.000000025M-0.0000005S"},
			{"combined_opposite_pg", "0.000000025 minutes -0.0000005 seconds"},
			{"combined_cancel", "PT0.000000005M-0.0000003S"},
			{"combined_subunits", "0.0002 milliseconds 0.8 microseconds"},
			{"large_combined", "PT0.000000025M-0.0000005S"},
			{"large_loss", "PT1.0000000000000001S"},
			{"scale_limit_cancel", "PT1e-16383S-1e-16383S"},
			{"scale_above", "PT1e-16384S"},
			{"scale_above_negative", "PT-1e-16384S"},
			{"precision_exact", "1.234000000 seconds"},
			{"precision_loss", "1.234001 seconds"},
			{"year_month", "2 years 3 months"},
			{"day_hour", "2 days 3 hours"},
			{"hour_minute", "2 hours 3 minutes"},
			{"minute_second", "2 minutes 3.123 seconds"},
			{"implicit", "2"},
			{"implicit_clock", "1:02"},
			{"range_loss", "1 day 1 second"},
			{"below_half", "0.0000001 seconds"},
			{"half", "0.0000005 seconds"},
			{"above_half", "0.0000006 seconds"},
			{"negative_loss", "-0.0000001 seconds"},
			{"mantissa_loss", "1.0000000000000001 seconds"},
			{"microsecond_tail", "0.00000100000000000000000000001 seconds"},
			{"iso_mantissa_loss", "PT1.0000000000000001S"},
			{"iso_large_loss", "PT2000000000.00000100000001S"},
			{"clock_loss", "00:00:01.0000001"},
			{"iso_alternative_loss", "P0000-00-00T00:00:01.0000001"},
			{"microsecond_loss", "0.1 microseconds"},
			{"millisecond_loss", "0.0001 milliseconds"},
			{"hour_loss", "0.0000000001 hours"},
			{"day_loss", "0.00000000001 days"},
			{"month_loss", "0.000000000001 months"},
			{"year_loss", "0.1 years"},
			{"combined_loss", "PT0.000000005M0.0000008S"},
		};
		const std::string fixture = name.substr(std::strlen("interval_text_"));
		const char *text = nullptr;
		for (const auto &entry : cases)
			if (fixture == entry.first)
			{
				text = entry.second;
				break;
			}
		if (text == nullptr)
			return arrow::Status::Invalid("unknown interval text fixture: ", fixture);
		if (fixture == "large_combined" || fixture == "large_loss")
		{
			arrow::LargeStringBuilder builder;
			ARROW_RETURN_NOT_OK(builder.Append(text));
			ARROW_RETURN_NOT_OK(builder.Finish(&values));
		}
		else
		{
			arrow::StringBuilder builder;
			ARROW_RETURN_NOT_OK(builder.Append(text));
			ARROW_RETURN_NOT_OK(builder.Finish(&values));
		}
	}
	else if (name == "text_valid" || name == "text_nul" || name == "text_invalid" ||
		name == "text_nul32" || name == "text_nul64" ||
		name == "text_invalid32" || name == "text_invalid64" ||
		name == "text_long" || name == "enum_invalid" || name == "oversized" ||
		name == "bad_offset")
	{
		arrow::StringBuilder builder;
		std::string text = "caf\xc3\xa9";
		if (name == "text_nul")
			text = std::string("ok\0tail", 7);
		if (name == "text_invalid")
			text = std::string("\xc3\x28", 2);
		if (name == "text_nul32" || name == "text_nul64")
		{
			text.assign(96, 'a');
			text[name == "text_nul32" ? 32 : 64] = '\0';
		}
		if (name == "text_invalid32" || name == "text_invalid64")
		{
			text.assign(96, 'a');
			const size_t boundary = name == "text_invalid32" ? 32 : 64;
			text[boundary - 1] = '\xc3';
			text[boundary] = '\x28';
		}
		if (name == "text_long")
			text = "long";
		if (name == "enum_invalid")
			text = "missing";
		if (name == "oversized")
			text = std::string(128 * 1024, 'x');
		ARROW_RETURN_NOT_OK(builder.Append(text));
		ARROW_RETURN_NOT_OK(builder.Finish(&values));
		if (name == "bad_offset")
		{
			int32_t offsets[] = {0, 1000};
			auto data = values->data()->Copy();
			data->buffers[1] = arrow::Buffer::FromString(
				std::string(reinterpret_cast<char *>(offsets), sizeof(offsets)));
			values = arrow::MakeArray(data);
		}
	}
	else if (name == "numeric_exact" || name == "numeric_round" || name == "numeric_scale_invalid")
	{
		ARROW_ASSIGN_OR_RAISE(auto type, arrow::Decimal128Type::Make(
											 10, name == "numeric_scale_invalid" ? INT_MIN : 3));
		arrow::Decimal128Builder builder(type);
		ARROW_RETURN_NOT_OK(
			builder.Append(arrow::Decimal128(name == "numeric_exact" ? 1200 : 1234)));
		ARROW_RETURN_NOT_OK(builder.Finish(&values));
	}
	else if (name == "time_exact" || name == "time_precise" || name == "time24")
	{
		arrow::Time64Builder builder(arrow::time64(arrow::TimeUnit::MICRO),
									 arrow::default_memory_pool());
		ARROW_RETURN_NOT_OK(builder.Append(name == "time24"		  ? 86400000000LL
										   : name == "time_exact" ? 1234000
																  : 1234567));
		ARROW_RETURN_NOT_OK(builder.Finish(&values));
	}
	else if (name == "timestamp_precise" || name == "timestamp_naive" || name == "timestamp_zone")
	{
		auto type = arrow::timestamp(arrow::TimeUnit::MICRO,
									 name == "timestamp_zone" ? "Europe/Berlin" : "");
		arrow::TimestampBuilder builder(type, arrow::default_memory_pool());
		ARROW_RETURN_NOT_OK(builder.Append(1767225600123456LL));
		ARROW_RETURN_NOT_OK(builder.Finish(&values));
	}
	else if (name == "cidr_host" || name == "cidr_exact")
	{
		arrow::FixedSizeBinaryBuilder builder(arrow::fixed_size_binary(18));
		uint8_t address[18] = {2, 24, 192, 168, 1, 0};
		if (name == "cidr_host")
			address[5] = 1;
		ARROW_RETURN_NOT_OK(builder.Append(address));
		ARROW_RETURN_NOT_OK(builder.Finish(&values));
	}
	else if (name == "metadata" || name == "limit" || name == "limit_fast" || name == "limit_stall")
	{
		arrow::Int32Builder builder;
		ARROW_RETURN_NOT_OK(builder.Append(42));
		ARROW_RETURN_NOT_OK(builder.Finish(&values));
	}
	else
		return arrow::Status::Invalid("unknown review fixture: ", name);
	return arrow::RecordBatch::Make(arrow::schema({arrow::field("value", values->type())}), 1,
									{values});
}

class ReviewMetadataStream : public arrow::flight::FlightDataStream
{
  public:
	explicit ReviewMetadataStream(std::unique_ptr<arrow::flight::FlightDataStream> stream)
		: stream_(std::move(stream))
	{
	}
	std::shared_ptr<arrow::Schema>
	schema() override
	{
		return stream_->schema();
	}
	arrow::Result<arrow::flight::FlightPayload>
	GetSchemaPayload() override
	{
		return stream_->GetSchemaPayload();
	}
	arrow::Result<arrow::flight::FlightPayload>
	Next() override
	{
		if (!metadata_sent_)
		{
			metadata_sent_ = true;
			arrow::flight::FlightPayload payload;
			payload.app_metadata = arrow::Buffer::FromString("progress");
			/* Arrow server DoGet uses a null IPC buffer as its local EOF marker.
			 * An empty buffer permits a metadata-only protobuf message. */
			payload.ipc_message.metadata = arrow::Buffer::FromString("");
			return payload;
		}
		return stream_->Next();
	}
	arrow::Status
	Close() override
	{
		return stream_->Close();
	}

  private:
	std::unique_ptr<arrow::flight::FlightDataStream> stream_;
	bool metadata_sent_ = false;
};
#endif
