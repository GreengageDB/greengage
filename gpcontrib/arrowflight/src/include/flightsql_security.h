/* Bounded credential reads shared by the PostgreSQL-free Flight runtimes. */
#ifndef FLIGHTSQL_SECURITY_H
#define FLIGHTSQL_SECURITY_H

#include "arrowflight_wire.h"
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <stdexcept>
#include <string>

constexpr size_t kFlightSqlMaxPemBytes = 1024 * 1024;
constexpr size_t kFlightSqlMaxTokenFileBytes = AF_MAX_TOKEN_BYTES + 2;

inline void
FlightSqlCheckTokenBytes(const std::string& token)
{
	/* Non-binary gRPC metadata accepts printable ASCII only. */
	for (unsigned char byte : token)
		if (byte < 0x20 || byte >= 0x7f)
			throw std::runtime_error(
				"Arrow Flight auth token contains control or non-ASCII characters");
}

inline std::string
FlightSqlReadFileBounded(const std::string& path, const char *label, size_t limit)
{
	/* Opening a FIFO must not wait before cancellation has an RPC to cancel. */
	const int fd = open(path.c_str(), O_RDONLY | O_NONBLOCK | O_CLOEXEC);
	if (fd < 0)
		throw std::runtime_error(std::string("could not open Arrow Flight ") + label + " file");
	struct Descriptor
	{
		int fd;
		~Descriptor() { close(fd); }
	} descriptor{fd};
	struct stat info;

	/* Validate the opened inode, retaining symlink-to-regular-file support. */
	if (fstat(fd, &info) != 0)
		throw std::runtime_error(std::string("could not inspect Arrow Flight ") + label + " file");
	if (!S_ISREG(info.st_mode))
		throw std::runtime_error(std::string("Arrow Flight ") + label + " must be a regular file");
	if (info.st_size > 0 && static_cast<uint64_t>(info.st_size) > limit)
		throw std::runtime_error(std::string("Arrow Flight ") + label + " file is too large");
	/* Read one sentinel byte past the limit, without growing an unbounded stream. */
	std::string contents(limit + 1, '\0');
	size_t length = 0;

	while (length < contents.size())
	{
		const ssize_t count = read(fd, contents.data() + length, contents.size() - length);

		/* Do not retry an interrupted read indefinitely during backend shutdown. */
		if (count < 0)
			throw std::runtime_error(std::string("could not read Arrow Flight ") + label + " file");
		if (count == 0)
			break;
		length += static_cast<size_t>(count);
	}
	if (length > limit)
		throw std::runtime_error(std::string("Arrow Flight ") + label + " file is too large");
	contents.resize(length);
	return contents;
}

#endif
