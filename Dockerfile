FROM ubuntu:24.04

RUN apt-get update -y &&\
    apt-get upgrade -y &&\
    apt-get install -y\
        build-essential\
        bison\
        flex\
        libreadline-dev\
        make\
        libc6-dev\
        libc6\
        zlib1g-dev\
        vim\
        libxml2-utils\
        docbook-xsl\
        xsltproc\
        bash\
        libssl-dev\
        iputils-ping

USER ubuntu

ENTRYPOINT "/bin/bash"