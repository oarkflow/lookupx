For deployment access, use the URL, username, and SSH key provided through
your organization's approved secrets channel. Do not commit credentials or
private keys to this repository. The deployment script uses the AWS CLI's
configured credential chain and can create the SSH key file locally when
needed; that file is ignored by Git.
