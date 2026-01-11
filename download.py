import bigfile

# Your user name in Nextcloud. You can find it by clicking on your avatar at
# the upper right hand corner of your screen. Then select "Settings". Then
# on the "Personal info" tab you will find "Username".
user_name='<user name>' 

# Your app password, which is NOT your user password. You can set it by
# clicking on your avatar at the upper right hand corner of your screen. Then
# "Settings". Then select the "Security" tab. On this tab you have to scroll
# all the way down where you will find a text field with "App name" in it.
# Fill in the name of this app that you desire and click on the button on the
# right of the text field. Then a string appears that will be the password that
# you need.
password='<password>'

host='<name of the host where Nextcloud is running>'

# Enter the name of the file that you want to upload. This may also be a path.
file='<name of file>'

# The path to the directory in Nextcloud where you want to download the file
# from. This starts from the root folder of your user in  Nextcloud. This 
# does not need to be a full URL or anything like that.
path='<path/to/directory>'

concurrent_transfers=<number of concurrent downloads>

# You are going to download a large file parallel in chunks. Provide the size
# of the chunks in bytes. Please bear in mind that the chunks are kept in 
# memory so so the amount of memory needed ("concurrent_transfers X chunk_size")
# should fit well within the memory of your system.
chunk_size=<size of the chunks in bytes>

# Instantiate the "bigfile" class.
bf=bigfile.bigfile(host,user_name,password,file,path,concurrent_transfers,chunk_size)

# Now get the file.
bf.download_file()
