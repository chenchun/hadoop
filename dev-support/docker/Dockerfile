
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Dockerfile for installing the necessary dependencies for building Hadoop.
# See BUILDING.txt.


FROM mirrors.tencent.com/iyunwei/ubuntu-openjdk-8-jdk

WORKDIR /root

ENV DEBIAN_FRONTEND noninteractive
ENV DEBCONF_TERSE true

RUN apt-get -q update

######
# Install common dependencies from packages
######
RUN apt-get -q install --no-install-recommends -y \
    ant \
    build-essential \
    bzip2 \
    cmake \
    curl \
    doxygen \
    fuse \
    g++ \
    gcc \
    git \
    gnupg-agent \
    make \
    maven \
    libbz2-dev \
    libcurl4-openssl-dev \
    libfuse-dev \
    libjansson-dev \
    libsnappy-dev \
    libssl-dev \
    libtool \
    openjdk-8-jdk \
    pinentry-curses \
    pkg-config \
    python \
    python2.7 \
    python2.7-dev \
    python-pip \
    rsync \
    snappy \
    zlib1g-dev

RUN mkdir /root/protobuf && \
    curl -L -s -S \
        https://github.com/protocolbuffers/protobuf/releases/download/v2.5.0/protobuf-2.5.0.tar.gz \
        -o /root/protobuf/protobuf-2.5.0.tar.gz && \
    cd /root/protobuf && tar -zxf protobuf-2.5.0.tar.gz && \
    cd /root/protobuf/protobuf-2.5.0 && ./configure && make && make install && ldconfig && \
    cd /root && rm -rf protobuf
RUN protoc --version

