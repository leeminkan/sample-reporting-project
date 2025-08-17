# metabase/Dockerfile

# Start from the official Metabase image we are using
FROM metabase/metabase:v0.56.1.4

# Switch to the root user to install packages
USER root

# Use the 'apk' package manager (for Alpine Linux) to add the C++ standard library
RUN apk add --no-cache libstdc++
