import boto3

polly_client = boto3.client('polly')

def synthesize_speech(text):
    response = polly_client.synthesize_speech(
        Text=text,
        OutputFormat='mp3',
        VoiceId='Joanna'
    )

    with open('encouragement.mp3', 'wb') as audio_file:
        audio_file.write(response['AudioStream'].read())
    print(f"Voice message saved as encouragement.mp3")